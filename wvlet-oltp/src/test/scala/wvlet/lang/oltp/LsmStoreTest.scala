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

import wvlet.lang.api.WvletLangException
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class LsmStoreTest extends UniTest:
  private def put(v: Long, kvs: (String, Option[String])*): TxnRecord = TxnRecord(
    v,
    kvs.map((k, x) => Write(Bytes(k), x.map(Bytes(_)))).toIndexedSeq
  )

  private def history = Seq(
    put(1, "a" -> Some("a1"), "b" -> Some("b1")),
    put(2, "a" -> Some("a2"), "c" -> Some("c2")),
    put(3, "b" -> None),
    put(4, "a" -> Some("a4"), "d" -> Some("d4"))
  )

  private def checkReads(lsm: LsmStore): Unit =
    lsm.get(Bytes("a"), 1).map(_.utf8) shouldBe Some("a1")
    lsm.get(Bytes("a"), 3).map(_.utf8) shouldBe Some("a2")
    lsm.get(Bytes("a"), 4).map(_.utf8) shouldBe Some("a4")
    lsm.get(Bytes("b"), 2).map(_.utf8) shouldBe Some("b1")
    lsm.get(Bytes("b"), 3) shouldBe None
    lsm.get(Bytes("c"), 1) shouldBe None
    def scan(v: Long) = lsm.scan(Bytes.empty, None, v).map((k, x) => s"${k.utf8}=${x.utf8}").toList
    scan(2) shouldBe List("a=a2", "b=b1", "c=c2")
    scan(4) shouldBe List("a=a4", "c=c2", "d=d4")
    lsm.scan(Bytes("b"), Some(Bytes("d")), 4).map(_._1.utf8).toList shouldBe List("c")

  test("should read at a version from the memtable") {
    val lsm = LsmStore.inMemory()
    lsm.apply(history)
    checkReads(lsm)
  }

  test("should read at a version across frozen memtables and runs") {
    val lsm = LsmStore.inMemory()
    history.foreach { r =>
      lsm.apply(Seq(r))
      lsm.freezeIfAbove(0) shouldBe true
      if r.version % 2 == 0 then
        lsm.flushOldest()
    }
    lsm.current.runs.size shouldBe 2
    lsm.current.frozen.size shouldBe 2
    checkReads(lsm)
    while lsm.flushOldest().nonEmpty do
      (
    )
    lsm.flushedVersion shouldBe 4L
    checkReads(lsm)
  }

  test("should keep what readers at the oldest snapshot see when compacting") {
    val lsm = LsmStore.inMemory()
    history.foreach { r =>
      lsm.apply(Seq(r))
      lsm.freezeIfAbove(0)
      lsm.flushOldest()
    }
    lsm.compact(minVersion = 2)
    lsm.current.runs.size shouldBe 1
    // Versions at or after 2 read the same; a1 (shadowed at 2) is gone
    lsm.get(Bytes("a"), 2).map(_.utf8) shouldBe Some("a2")
    lsm.get(Bytes("b"), 2).map(_.utf8) shouldBe Some("b1")
    lsm.get(Bytes("a"), 1) shouldBe None
    lsm.apply(Seq(put(5, "e" -> Some("e5"))))
    lsm.freezeIfAbove(0)
    lsm.flushOldest()
    lsm.compact(minVersion = 5)
    // The tombstone of b and the old versions of a are dropped
    lsm.current.runs.head.size shouldBe 4L
    lsm.scan(Bytes.empty, None, 5).map(_._1.utf8).toList shouldBe List("a", "c", "d", "e")
  }

  test("should reopen the runs a manifest lists") {
    val dir = OltpTestDirs.newDir("lsm")
    val lsm = LsmStore.open(dir)
    lsm.apply(history.take(2))
    lsm.freezeIfAbove(0)
    lsm.flushOldest()
    lsm.apply(history.drop(2))
    lsm.freezeIfAbove(0)
    lsm.flushOldest()
    lsm.compact(minVersion = 0)
    lsm.close()
    val reopened = LsmStore.open(dir)
    reopened.flushedVersion shouldBe 4L
    reopened.current.runs.size shouldBe 1
    checkReads(reopened)
    reopened.close()
  }

  private def runFiles(dir: IOPath): Set[String] =
    FileSystem.list(dir).map(_.fileName).filter(_ != LsmStore.manifestName).toSet

  private def flushEach(lsm: LsmStore, records: Seq[TxnRecord]): Unit = records.foreach { r =>
    lsm.apply(Seq(r))
    lsm.freezeIfAbove(0)
    lsm.flushOldest()
  }

  test("should convert the runs of older builds, also after a crash midway") {
    val old1 = Seq(
      Versioned(Bytes("a"), 2, Some(Bytes("a2"))),
      Versioned(Bytes("a"), 1, Some(Bytes("a1"))),
      Versioned(Bytes("b"), 1, Some(Bytes("b1"))),
      Versioned(Bytes("c"), 2, Some(Bytes("c2")))
    )
    val old2 = Seq(
      Versioned(Bytes("a"), 4, Some(Bytes("a4"))),
      Versioned(Bytes("b"), 3, None),
      Versioned(Bytes("d"), 4, Some(Bytes("d4")))
    )
    val dir = OltpTestDirs.newDir("old")
    OldRunFiles.write(dir / "run-2.sst", 4, old2)
    OldRunFiles.write(dir / "run-1.sst", 2, old1)
    // The second conversion fails on a damaged file and leaves the first one done
    val good = OltpTestDirs.readFile(dir / "run-1.sst")
    val bad  = good.clone()
    bad(30) = (bad(30) ^ 1).toByte
    FileSystem.writeBytes(dir / "run-1.sst", bad)
    OldRunFiles.writeManifest(dir, 4, Seq("run-2.sst", "run-1.sst"))
    intercept[WvletLangException](LsmStore.open(dir)).getMessage shouldContain "CRC mismatch"
    runFiles(dir).contains("run-2.sst") shouldBe false
    runFiles(dir).contains("run-1.sst") shouldBe true
    FileSystem.writeBytes(dir / "run-1.sst", good)
    // A crash may also leave a file that no manifest names
    FileSystem.writeBytes(dir / "run-x.run", good)
    for _ <- 0 until 2 do
      val lsm = LsmStore.open(dir)
      lsm.flushedVersion shouldBe 4L
      lsm.current.runs.map(_.maxVersion) shouldBe Vector(4L, 2L)
      checkReads(lsm)
      runFiles(dir) shouldBe lsm.current.runs.flatMap(_.files.map(_.path.fileName)).toSet
      lsm.close()
  }

  test("should delete the files of compacted runs once no scan reads them") {
    val dir = OltpTestDirs.newDir("retire")
    val lsm = LsmStore.open(dir, BlockCache(0), maxFileBytes = 1)
    flushEach(lsm, history)
    val before = runFiles(dir)
    before.size shouldBe 7
    val scan = lsm.scan(Bytes.empty, None, 4)
    scan.next()._2.utf8 shouldBe "a4"
    lsm.compact(minVersion = 4)
    val after = lsm.current.runs.flatMap(_.files.map(_.path.fileName)).toSet
    after.size shouldBe 3
    runFiles(dir) shouldBe before ++ after
    scan.map(_._2.utf8).toList shouldBe List("c2", "d4")
    runFiles(dir) shouldBe after
    lsm.scan(Bytes.empty, None, 4).map(_._2.utf8).toList shouldBe List("a4", "c2", "d4")
    lsm.close()
    intercept[WvletLangException](lsm.get(Bytes("a"), 4)).getMessage shouldContain "closed"
  }

  test("should scan after a merge that leaves no row") {
    val lsm = LsmStore.open(OltpTestDirs.newDir("no-rows"))
    Seq(put(1, "a" -> Some("a1")), put(2, "a" -> None)).foreach { r =>
      lsm.apply(Seq(r))
      lsm.freezeIfAbove(0)
      lsm.flushOldest()
    }
    lsm.compact(2)
    lsm.current.runs.map(_.size) shouldBe Vector(0L)
    lsm.scan(Bytes.empty, None, 2).toList shouldBe Nil
    lsm.apply(Seq(put(3, "b" -> Some("b3"))))
    lsm.scan(Bytes.empty, None, 3).map(_._1.utf8).toList shouldBe List("b")
    lsm.close()
  }

  test("should change nothing when a compaction is stopped") {
    val dir = OltpTestDirs.newDir("stopped")
    val lsm = LsmStore.open(dir, maxFileBytes = 1)
    flushEach(lsm, history)
    val before = runFiles(dir)
    lsm.stopCompaction()
    lsm.compact(minVersion = 4)
    lsm.current.runs.size shouldBe 4
    runFiles(dir) shouldBe before
    checkReads(lsm)
    lsm.close()
  }

  test("should read right while runs are flushed and compacted") {
    val dir     = OltpTestDirs.newDir("concurrent")
    val lsm     = LsmStore.open(dir, BlockCache(20000), maxFileBytes = 5000)
    val keys    = 200
    val stop    = java.util.concurrent.atomic.AtomicBoolean(false)
    val applied = java.util.concurrent.atomic.AtomicLong(0)
    val checked = java.util.concurrent.atomic.AtomicLong(0)
    val failure = java.util.concurrent.atomic.AtomicReference[Throwable]()
    // Compactions keep the versions that many commits before the newest one
    val kept = 2000
    // A reader that was paused for longer than that may miss its version
    def failAt(v: Long, message: String): Unit =
      if applied.get() - v <= kept then
        throw IllegalStateException(message)
    // Version v writes key v % keys
    def key(i: Long): Bytes = Bytes(f"k${i}%04d")
    val readers             = (0 until 4).map { r =>
      Thread { () =>
        val rnd = scala.util.Random(r)
        try
          while !stop.get() do
            val v = applied.get()
            if v >= keys then
              val i = rnd.nextInt(keys).toLong
              // The newest version at or below v that wrote key i
              val expected = v - Math.floorMod(v - i, keys.toLong)
              val got      = lsm.get(key(i), v).map(_.utf8)
              if got.forall(!_.startsWith(s"${expected}-")) then
                failAt(v, s"key ${i} at ${v}: ${got.map(_.take(10))}")
              else
                checked.incrementAndGet()
              if rnd.nextInt(20) == 0 then
                val n = lsm.scan(Bytes.empty, None, v).size
                if n != keys then
                  failAt(v, s"${n} keys at ${v}")
        catch
          case e: Throwable =>
            failure.compareAndSet(null, e)
            ()
      }
    }
    readers.foreach(_.start())
    for v <- 1 to 6000 do
      lsm.apply(Seq(put(v, (f"k${v % keys}%04d", Some(s"${v}-" + "x" * 100)))))
      applied.set(v)
      if v % 100 == 0 then
        lsm.freezeIfAbove(0)
        lsm.flushOldest()
        if lsm.current.runs.size > 4 then
          lsm.compact(minVersion = v - kept)
    stop.set(true)
    readers.foreach(_.join())
    Option(failure.get()).foreach(e => throw e)
    (checked.get() > 0) shouldBe true
    runFiles(dir) shouldBe lsm.current.runs.flatMap(_.files.map(_.path.fileName)).toSet
    lsm.close()
  }

end LsmStoreTest
