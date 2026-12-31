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
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class HistoryMarksTest extends UniTest:
  private def put(s: OltpStore, k: String): Long =
    val tx = s.begin()
    tx.put(Bytes(k), Bytes(k))
    tx.commit()

  private def all(s: TransactionSource, v: Long): Seq[String] =
    s.scan(KeyRange(Bytes.empty, None), v).map(_._1.utf8).toSeq

  private def manifestHead(dir: IOPath): String = FileSystem
    .readString(dir / "runs" / LsmStore.manifestName)
    .linesIterator
    .next()

  private def withStore[A](dir: IOPath, config: OltpConfig = OltpConfig())(
      body: OltpStore => A
  ): A =
    val s = OltpStore.open(dir, config)
    try body(s)
    finally s.close()

  test("should start a mark with the first commit after each open") {
    val dir   = OltpTestDirs.newDir("marks")
    val first =
      withStore(dir) { s =>
        s.markAt(0) shouldBe Some(0L)
        s.markAt(1) shouldBe None
        put(s, "a") shouldBe 1L
        put(s, "b") shouldBe 2L
        val m = s.markAt(1).get
        (m > 0) shouldBe true
        s.markAt(2) shouldBe Some(m)
        s.lastVersionOf(m) shouldBe None
        m
      }
    // An open that commits nothing leaves no mark
    withStore(dir)(_.markAt(2) shouldBe Some(first))
    withStore(dir) { s =>
      put(s, "c") shouldBe 3L
      Seq(1L, 2L).map(s.markAt) shouldBe Seq(Some(first), Some(first))
      s.markAt(3).exists(m => m != first && m > 0) shouldBe true
      s.markAt(4) shouldBe None
      s.lastVersionOf(first) shouldBe Some(2L)
      s.lastVersionOf(12345) shouldBe None
    }
  }

  test("should not open with the log of another store, or one that ends before the runs") {
    def newStore(commits: Int): IOPath =
      val dir = OltpTestDirs.newDir("logs")
      withStore(dir, OltpConfig(memtableBytes = 1))(s =>
        (1 to commits).foreach(i => put(s, s"k${i}"))
      )
      dir
    def openWithLogOf(other: IOPath): StatusCode =
      val dir = newStore(5)
      FileSystem.deleteRecursively(dir / "log")
      FileSystem.createDirectory(dir / "log")
      FileSystem
        .list(other / "log")
        .foreach(p => FileSystem.writeBytes(dir / "log" / p.fileName, FileSystem.readBytes(p)))
      intercept[WvletLangException](OltpStore.open(dir)).statusCode
    openWithLogOf(newStore(9)) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    openWithLogOf(newStore(2)) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    openWithLogOf(OltpTestDirs.newDir("empty")) shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should keep the marks through flushes, merges, and a truncated log") {
    val dir    = OltpTestDirs.newDir("marks-runs")
    val config = OltpConfig().withMemtableBytes(1).withMergeWidth(2)
    val marks  = (1 to 6).map { i =>
      // One log segment per append, so that each flush drops the segments before the last
      val s = OltpStore(
        config,
        SegmentCommitLog(dir / "log", segmentBytes = 1),
        LsmStore.open(dir / "runs")
      )
      try
        put(s, s"k${i}")
        s.markAt(i).get
      finally
        s.close()
    }
    marks.distinct.size shouldBe 6
    val log = SegmentCommitLog(dir / "log")
    try (log.readFrom(1).next().version > 1) shouldBe true
    finally log.close()
    withStore(dir, config) { s =>
      (1L to 6L).map(s.markAt(_).get) shouldBe marks
      all(s, 6) shouldBe (1 to 6).map(i => s"k${i}")
    }
  }

  test("should keep the marks in a checkpoint of a log on an object store") {
    val storage                              = MemoryLogStorage()
    def open(): (ObjectCommitLog, OltpStore) =
      val log = ObjectCommitLog.open(storage, "test/1")
      (log, OltpStore(OltpConfig(), log, LsmStore.inMemory()))
    val marks = (1 to 3).map { i =>
      val (log, s) = open()
      try
        put(s, s"k${i}")
        log.checkpointNow() shouldBe true
        s.markAt(i).get
      finally
        s.close()
    }
    val (_, s) = open()
    try
      (1L to 3L).map(s.markAt(_).get) shouldBe marks
      all(s, 3) shouldBe Seq("k1", "k2", "k3")
    finally
      s.close()
  }

  test("should neither show the marks nor let a transaction write them") {
    val store = OltpStore.inMemory()
    try
      put(store, "a")
      val key     = HistoryMarks.write(1, 1).key
      val replica = store.newReplica()
      try
        // The simulator and applications may use other keys that start with 0x00
        val tx = store.begin()
        tx.put(Bytes(Array[Byte](0, 1)), Bytes("x"))
        tx.commit() shouldBe 2L
        replica.waitFor(2, 10000) shouldBe true
        Seq[TransactionSource](store, replica).foreach { s =>
          s.get(key, 2) shouldBe None
          s.scan(KeyRange(Bytes.empty, None), 2).size shouldBe 2
          s.scan(HistoryMarks.keys, 2).size shouldBe 0
          s.scan(KeyRange(Bytes("a"), None), 2).size shouldBe 1
        }
      finally
        replica.close()
      store.changes(0, 1) shouldBe
        Seq(TxnRecord(1, IndexedSeq(Write(Bytes("a"), Some(Bytes("a"))))))
      val tx = store.begin()
      tx.delete(key)
      intercept[WvletLangException](tx.commit()).statusCode shouldBe StatusCode.INVALID_ARGUMENT
      put(store, "b") shouldBe 3L
    finally
      store.close()
  }

  test("should refuse older builds from the first marked commit on, and not before") {
    val dir = OltpTestDirs.newDir("marks-manifest")
    withStore(dir) { s =>
      FileSystem.exists(dir / "runs" / LsmStore.manifestName) shouldBe false
      put(s, "a")
      manifestHead(dir) shouldBe "wvlet-oltp-runs 3"
    }
    // The runs of a store from before marks, which only reads keep as they are
    val manifest = dir / "runs" / LsmStore.manifestName
    FileSystem.writeString(manifest, "wvlet-oltp-runs 2\n0\n")
    withStore(dir)(s => all(s, 1) shouldBe Seq("a"))
    manifestHead(dir) shouldBe "wvlet-oltp-runs 2"
    withStore(dir)(put(_, "b"))
    manifestHead(dir) shouldBe "wvlet-oltp-runs 3"
  }

end HistoryMarksTest
