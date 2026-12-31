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
package wvlet.lang.oltp.mirror

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogTable
import wvlet.lang.engine.catalog.lstore.OltpMirror
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.HeldLog
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.MemoryCommitLog
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.OltpTestDirs
import wvlet.lang.oltp.SegmentCommitLog
import wvlet.lang.oltp.Transaction
import wvlet.lang.oltp.TxnRecord
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class MirrorSubscriberTest extends UniTest:
  import MirrorFixture.*

  test("should seed every table at the first cut, then apply each cut as one commit") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("cuts")
    // Compactions are commits of their own
    val sub = MirrorSubscriber(store, w, config.noCompactAt())
    try
      commit(store, Seq(1L -> Some(10L), 2L -> Some(20L)))
      commit(store, Seq(3L -> Some(30L)))
      sub.cut() shouldBe Some(2L)
      rows(w) shouldBe storeRows(store, 2)
      sub.version shouldBe Some(2L)

      // Updates, deletes, and a key written twice, over three transactions
      commit(store, Seq(1L -> Some(11L), 2L -> None))
      commit(store, Seq(4L -> Some(40L), 4L -> None, 5L -> Some(50L)))
      commit(store, Seq(2L -> Some(21L), 3L -> None))
      val head = w.catalog.head
      sub.cut() shouldBe Some(5L)
      w.catalog.head shouldBe head + 1
      rows(w) shouldBe Seq(1L -> 11L, 2L -> 21L, 5L -> 50L)
      rows(w) shouldBe storeRows(store, 5)
      store.pinned shouldBe Map(sub.pinName -> 5L)

      // Nothing new: no commit
      sub.cut() shouldBe None
      w.catalog.head shouldBe head + 1
      // A transaction that writes no mirrored key still moves the mirror's version
      commit(store, Nil)
      sub.cut() shouldBe Some(6L)
      rows(w) shouldBe storeRows(store, 6)
    finally
      store.close()
  }

  test("should record the source's version in the commit and on every table") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("props")
    val sub   = MirrorSubscriber(store, w, config)
    try
      commit(store, Seq(1L -> Some(10L)))
      sub.cut()
      Seq("even", "odd").foreach { t =>
        OltpMirror.mirrorOf(w.catalog.latest.tableNamed(t).get._2.properties) shouldBe
          Some("src" -> Some(1L))
      }
    finally
      store.close()
  }

  test("should resume from the mirror's version after a restart, without re-seeding") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("resume")
    try
      commit(store, Seq(1L -> Some(10L)))
      MirrorSubscriber(store, w, config).cut() shouldBe Some(1L)
      commit(store, Seq(1L -> Some(11L), 2L -> Some(20L)))
      val again = MirrorSubscriber(store, w, config)
      again.resume() shouldBe Some(1L)
      again.cut() shouldBe Some(2L)
      rows(w) shouldBe storeRows(store, 2)
    finally
      store.close()
  }

  test("should refuse to resume a mirror that is ahead of its store") {
    val w     = newWarehouse("ahead")
    val store = OltpStore.inMemory()
    try
      commit(store, Seq(1L -> Some(10L)))
      commit(store, Seq(2L -> Some(20L)))
      MirrorSubscriber(store, w, config).cut() shouldBe Some(2L)
    finally
      store.close()
    val other = OltpStore.inMemory()
    try
      commit(other, Seq(3L -> Some(30L)))
      val sub = MirrorSubscriber(other, w, config)
      val e   = intercept[WvletLangException](sub.resume())
      e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
      other.pinned shouldBe Map.empty
    finally
      other.close()
  }

  test("should reject a retried or stale batch and leave the mirror as it is") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("retry")
    val sub   = MirrorSubscriber(store, w, config)
    try
      commit(store, Seq(1L -> Some(10L)))
      commit(store, Seq(2L -> Some(20L)))
      sub.cut() shouldBe Some(2L)
      sub.applyBatch(1, 2) shouldBe false
      sub.applyBatch(0, 1) shouldBe false
      rows(w) shouldBe storeRows(store, 2)
      // A cut built from an older version still lands exactly at its cut
      commit(store, Seq(1L -> None))
      sub.applyBatch(0, 3) shouldBe true
      rows(w) shouldBe storeRows(store, 3)
    finally
      store.close()
  }

  test("should cut by a delete file and a file of new rows, or rewrite with copy-on-write") {
    Seq(false, true).foreach { cow =>
      val store = OltpStore.inMemory()
      val w     = newWarehouse("modes")
      val sub   = MirrorSubscriber(store, w, config.noCompactAt().withCopyOnWrite(cow))
      try
        commit(store, (0L until 10L).map(k => k -> Some(k * 10)))
        sub.cut() shouldBe Some(1L)
        commit(store, Seq(2L -> Some(21L), 4L -> None))
        commit(store, Seq(12L -> Some(120L)))
        sub.cut() shouldBe Some(3L)
        rows(w) shouldBe storeRows(store, 3)
        val view = w.catalog.latest
        val even = view.tableNamed("even").get._1
        if cow then
          view.deleteFiles(even) shouldBe Nil
          view.files(even).size shouldBe 1
        else
          // The seeded file stays, under a delete file of keys 2, 4, and 12
          view.deleteFiles(even).map(_._2.file.rows) shouldBe Seq(3L)
          view.files(even).map(_._2.file.rows) shouldBe Seq(5L, 2L)
      finally
        store.close()
    }
  }

  test("should compact a table once its delete files hold more than compactAt of its rows") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("compact")
    val sub   = MirrorSubscriber(store, w, config.withCompactAt(0.2))
    try
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      def deleteFiles = w.catalog.latest.deleteFiles(w.catalog.latest.tableNamed("even").get._1)
      // 1 delete row of 11 data rows: under a fifth
      commit(store, Seq(2L -> Some(200L)))
      sub.cut() shouldBe Some(2L)
      deleteFiles.size shouldBe 1
      // 3 delete rows of 12 data rows: over a fifth, so a compaction follows the cut
      commit(store, Seq(4L -> Some(400L), 6L -> None))
      sub.cut() shouldBe Some(3L)
      deleteFiles shouldBe Nil
      // The older files merged; the last cut's file is newer than every delete file
      w.catalog.latest.files(w.catalog.latest.tableNamed("even").get._1).size shouldBe 2
      rows(w) shouldBe storeRows(store, 3)
    finally
      store.close()
  }

  test("should cut while a background compaction runs, and compact after the last cut") {
    val store   = OltpStore.inMemory()
    val w       = newWarehouse("background")
    val sub     = MirrorSubscriber(store, w, config.withCompactAt(0.0).withBackgroundCompaction())
    val started = CountDownLatch(1)
    val release = CountDownLatch(1)
    val runs    = AtomicInteger(0)
    sub.onBackgroundCompaction =
      (_, _) =>
        runs.incrementAndGet()
        started.countDown()
        release.await(1, TimeUnit.MINUTES)
    def deleteFiles = Seq("even", "odd").flatMap(t =>
      w.catalog.latest.tableNamed(t).toSeq.flatMap((id, _) => w.catalog.latest.deleteFiles(id))
    )
    try
      commit(store, (0L until 40L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      commit(store, Seq(2L -> Some(200L), 3L -> None))
      sub.cut() shouldBe Some(2L)
      // The compaction thread holds after its first compaction, and cuts still land
      started.await(1, TimeUnit.MINUTES) shouldBe true
      (3L to 12L).foreach { v =>
        commit(store, Seq(v * 3 -> Some(v), (v * 5) % 40 -> None))
        sub.cut() shouldBe Some(v)
        rows(w) shouldBe storeRows(store, v)
      }
      deleteFiles.nonEmpty shouldBe true
      release.countDown()
      sub.awaitCompaction()
      // One more compaction ran after the cuts and retired every delete file
      runs.get() shouldBe 2
      deleteFiles shouldBe Nil
      rows(w) shouldBe storeRows(store, 12)
    finally
      release.countDown()
      sub.close()
      store.close()
  }

  test("should keep every cut exact while compactions commit between them") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("race")
    val sub   = MirrorSubscriber(store, w, config.withCompactAt(0.0).withBackgroundCompaction())
    val runs  = AtomicInteger(0)
    sub.onBackgroundCompaction = (_, _) => runs.incrementAndGet()
    try
      commit(store, (0L until 100L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      (2L to 60L).foreach { v =>
        commit(
          store,
          Seq((v * 7) % 100 -> Some(v), (v * 11) % 100 -> None, (v * 13) % 100 -> Some(v))
        )
        sub.cut() shouldBe Some(v)
        rows(w) shouldBe storeRows(store, v)
      }
      sub.awaitCompaction()
      (runs.get() > 0) shouldBe true
      rows(w) shouldBe storeRows(store, 60)
    finally
      sub.close()
      store.close()
  }

  test("should stop compacting once closed, and keep cutting") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("closed")
    val sub   = MirrorSubscriber(store, w, config.withCompactAt(0.0).withBackgroundCompaction())
    try
      commit(store, (0L until 10L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      sub.close()
      commit(store, Seq(2L -> Some(20L)))
      sub.cut() shouldBe Some(2L)
      sub.awaitCompaction()
      rows(w) shouldBe storeRows(store, 2)
      w.catalog.latest.deleteFiles(w.catalog.latest.tableNamed("even").get._1).size shouldBe 1
    finally
      store.close()
  }

  test("should seed a table added to the mirror in the same commit as the next cut") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("add-table")
    try
      commit(store, Seq(1L -> Some(10L), 2L -> Some(20L)))
      MirrorSubscriber(store, w, config.withTables(Seq(odd))).cut() shouldBe Some(1L)
      rows(w) shouldBe Seq(1L -> 10L)
      commit(store, Seq(3L -> Some(30L)))
      val head = w.catalog.head
      MirrorSubscriber(store, w, config.noCompactAt()).cut() shouldBe Some(2L)
      w.catalog.head shouldBe head + 1
      rows(w) shouldBe storeRows(store, 2)
    finally
      store.close()
  }

  test(
    "should seed a table that exists but isn't mirrored yet, and leave newer tables as they are"
  ) {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("unmirrored")
    try
      commit(store, Seq(1L -> Some(10L), 2L -> Some(20L)))
      MirrorSubscriber(store, w, config.withTables(Seq(odd))).cut() shouldBe Some(1L)
      w.replace("even", schema, Seq(ZSet.batchOf(schema, Seq(IndexedSeq(8L, 80L)))), Map.empty)
      commit(store, Seq(4L -> Some(40L)))
      val sub = MirrorSubscriber(store, w, config)
      sub.cut() shouldBe Some(2L)
      rows(w) shouldBe storeRows(store, 2)
      // A cut of odd alone moves it to 4; the next full cut rewrites only even
      commit(store, Seq(3L -> Some(30L)))
      commit(store, Seq(6L -> Some(60L)))
      MirrorSubscriber(store, w, config.withTables(Seq(odd))).cut() shouldBe Some(4L)
      sub.cut() shouldBe Some(4L)
      rows(w) shouldBe storeRows(store, 4)
    finally
      store.close()
  }

  test("should refuse a table another source mirrors") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("other-source")
    try
      commit(store, Seq(1L -> Some(10L)))
      MirrorSubscriber(store, w, config.withSourceId("other")).cut()
      intercept[WvletLangException](MirrorSubscriber(store, w, config).cut()).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    finally
      store.close()
  }

  test("should re-seed when the log no longer holds the changes after the mirror's version") {
    val dir = OltpTestDirs.newDir("mirror-reseed")
    // One log segment per append, so flushes truncate the log at once
    val store = OltpStore(
      OltpConfig().withMemtableBytes(1),
      SegmentCommitLog(dir.resolve("log"), segmentBytes = 1),
      LsmStore.open(dir.resolve("runs"))
    )
    val w   = newWarehouse("reseed")
    val sub = MirrorSubscriber(store, w, config)
    try
      commit(store, Seq(1L -> Some(10L)))
      sub.cut() shouldBe Some(1L)
      store.dropPin(sub.pinName)
      (2L to 20L).foreach(k => commit(store, Seq(k -> Some(k * 10))))
      // Flushes truncate the log behind them without the pin
      HeldLog.eventually("the log still holds the changes after version 1")(expired(store, 1))
      sub.cut() shouldBe Some(20L)
      rows(w) shouldBe storeRows(store, 20)
    finally
      store.close()
  }

  test("should pin the log again for a mirror that is up to date") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("pin-again")
    val sub   = MirrorSubscriber(store, w, config)
    try
      commit(store, Seq(1L -> Some(10L)))
      sub.cut() shouldBe Some(1L)
      // As turning the mirror off does
      store.dropPin(sub.pinName)
      sub.cut() shouldBe None
      store.pinned shouldBe Map(sub.pinName -> 1L)
    finally
      store.close()
  }

  test("should pin the log before a rebuild copies the tables, but never move the pin up first") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("pin-rebuild")
    val pins  = scala.collection.mutable.ListBuffer.empty[Map[String, Long]]
    val seen  = odd.copy(decodeRow =
      (pk, v) =>
        pins += store.pinned
        odd.decodeRow(pk, v)
    )
    val sub = MirrorSubscriber(store, w, config.withTables(Seq(even, seen)))
    try
      commit(store, Seq(1L -> Some(10L)))
      sub.cut() shouldBe Some(1L)
      pins.toList.distinct shouldBe List(Map(sub.pinName -> 1L))
      store.dropPin(sub.pinName)
      pins.clear()
      sub.rebuild() shouldBe 1L
      pins.toList.distinct shouldBe List(Map(sub.pinName -> 1L))

      commit(store, Seq(1L -> Some(11L)))
      pins.clear()
      sub.rebuild() shouldBe 2L
      pins.toList.distinct shouldBe List(Map(sub.pinName -> 1L))
      store.pinned shouldBe Map(sub.pinName -> 2L)
    finally
      store.close()
  }

  test("should go on cutting after a compaction failed, and compact with a later cut") {
    withStore("compaction-fails") { (store, w) =>
      val sub         = MirrorSubscriber(store, w, config.withCompactAt(0.0))
      def deleteFiles = w.catalog.latest.deleteFiles(w.catalog.latest.tableNamed("even").get._1)
      commit(store, Seq(2L -> Some(20L), 4L -> Some(40L)))
      sub.cut() shouldBe Some(1L)
      w.refresh()
      // A merge-on-read cut reads no data file, but the compaction after it needs this one
      val file  = IOPath.parse(w.table("even").asInstanceOf[LogTable].logFiles.head.path)
      val aside = IOPath.parse(s"${file}.aside")
      FileSystem.atomicReplace(file, aside)
      commit(store, Seq(2L -> Some(21L)))
      sub.cut() shouldBe Some(2L)
      deleteFiles.size shouldBe 1
      FileSystem.atomicReplace(aside, file)
      commit(store, Seq(4L -> Some(41L)))
      sub.cut() shouldBe Some(3L)
      deleteFiles shouldBe Nil
      rows(w) shouldBe Seq(2L -> 21L, 4L -> 41L)
    }
  }

  test("should retry a copy-on-write cut whose files a compaction retired, up to maxRetries") {
    withStore("retired-files") { (store, w) =>
      var compactions = 0
      var tries       = 0
      // Runs while a cut is open, before it commits
      val compacted = even.copy(decodeRow =
        (pk, v) =>
          tries += 1
          if compactions > 0 then
            compactions -= 1
            val other = w.sibling()
            val view  = other.catalog.latest
            val files = view.files(view.tableNamed("even").get._1).map(_._1)
            other.rewriteFilesAt("even", other.catalog.head, files, Nil).isDefined shouldBe true
          even.decodeRow(pk, v)
      )
      val sub = MirrorSubscriber(
        store,
        w,
        config.withTables(Seq(compacted)).noCompactAt().withCopyOnWrite().withMaxRetries(2)
      )
      commit(store, Seq(2L -> Some(20L), 4L -> Some(40L)))
      sub.cut() shouldBe Some(1L)

      commit(store, Seq(2L -> Some(21L)))
      tries = 0
      compactions = 1
      sub.cut() shouldBe Some(2L)
      tries shouldBe 2
      rows(w) shouldBe Seq(2L -> 21L, 4L -> 40L)

      commit(store, Seq(4L -> Some(41L)))
      tries = 0
      compactions = Int.MaxValue
      val e = intercept[WvletLangException](sub.cut())
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      e.getMessage shouldContain "after 3 tries"
      tries shouldBe 3
      sub.version shouldBe Some(2L)
      rows(w) shouldBe Seq(2L -> 21L, 4L -> 40L)

      compactions = 0
      sub.cut() shouldBe Some(3L)
      rows(w) shouldBe Seq(2L -> 21L, 4L -> 41L)
    }
  }

  /** A store that gets a commit and a compaction before each snapshot of a version but the first */
  private class BusyStore extends OltpStore(OltpConfig(), MemoryCommitLog(), LsmStore.inMemory()):
    var snapshotsOpened = 0

    override def beginAt(v: Long, iso: Isolation): Transaction =
      snapshotsOpened += 1
      if snapshotsOpened > 1 then
        MirrorFixture.commit(this, Nil)
        compact()
      super.beginAt(v, iso)

  test("should copy several tables at one version while commits and compactions go on") {
    val store = BusyStore()
    val w     = newWarehouse("busy-seed")
    try
      commit(store, Seq(1L -> Some(10L), 2L -> Some(20L)))
      MirrorSubscriber(store, w, config).cut() shouldBe Some(1L)
      rows(w) shouldBe Seq(1L -> 10L, 2L -> 20L)
    finally
      store.close()
  }

  test("should add several tables to a mirror while commits and compactions go on") {
    val store = BusyStore()
    val w     = newWarehouse("busy-add")
    try
      commit(store, Seq(1L -> Some(10L), 2L -> Some(20L)))
      MirrorSubscriber(store, w, config.withTables(Seq(odd))).cut() shouldBe Some(1L)
      val to   = commit(store, Seq(4L -> Some(40L)))
      val head = w.catalog.head
      store.snapshotsOpened = 0
      val all = config
        .noCompactAt()
        .withTables(Seq(odd, even, even.copy(name = "empty", prefix = Bytes("c/"))))
      MirrorSubscriber(store, w, all).cut() shouldBe Some(to)
      rows(w) shouldBe Seq(1L -> 10L, 2L -> 20L, 4L -> 40L)
      w.catalog.head shouldBe head + 1
    finally
      store.close()
  }

  /** A log whose next read fails while `failing` */
  private class FlakyLog extends MemoryCommitLog():
    var failing = false

    override def readFrom(version: Long): Iterator[TxnRecord] =
      if failing then
        failing = false
        throw java.io.IOException("Too many open files")
      super.readFrom(version)

  test(
    "should apply the changes after a failed read of the log, without copying the tables again"
  ) {
    val log   = FlakyLog()
    val store = OltpStore(OltpConfig(), log, LsmStore.inMemory())
    val w     = newWarehouse("read-error")
    val sub   = MirrorSubscriber(store, w, config.noCompactAt())
    try
      commit(store, Seq(2L -> Some(20L), 4L -> Some(40L)))
      sub.cut() shouldBe Some(1L)
      commit(store, Seq(2L -> Some(21L)))
      log.failing = true
      intercept[java.io.IOException](sub.cut())
      sub.version shouldBe Some(1L)
      sub.cut() shouldBe Some(2L)
      rows(w) shouldBe Seq(2L -> 21L, 4L -> 40L)
      // The copy of version 1 is still there, under a delete file of the changed key
      val view = w.catalog.latest
      view.deleteFiles(view.tableNamed("even").get._1).size shouldBe 1
    finally
      store.close()
  }

  private def expired(store: OltpStore, from: Long): Boolean =
    try
      store.changes(from, store.currentVersion)
      false
    catch
      case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
        true

end MirrorSubscriberTest
