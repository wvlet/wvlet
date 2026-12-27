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

import wvlet.lang.oltp.sim.SimCrash
import wvlet.lang.oltp.sim.SimFileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import scala.util.Random
import scala.util.control.NonFatal

/**
  * Power losses during flushes, compactions, log truncations, and the conversion of an older store,
  * on a disk that tears unsynced writes and loses unsynced names. After each one, the log and the
  * runs together must read as the history up to a version at or after the last acknowledged one.
  */
class RunCrashTest extends UniTest:
  private val dir  = IOPath.parse("/store/runs")
  private val logs = IOPath.parse("/store/log")

  /** A history over a few keys, with deletes, that is the same whenever it is written again */
  private class History(seed: Int):
    private def key(i: Int): Bytes = Bytes(f"key-${i}%02d")

    def record(v: Long): TxnRecord =
      val rnd = Random(seed * 100003L + v)
      TxnRecord(
        v,
        rnd
          .shuffle((0 until 12).toList)
          .take(1 + rnd.nextInt(3))
          .map(i => Write(key(i), Option.when(rnd.nextInt(4) > 0)(Bytes(s"${v}-" + "x" * i * 9))))
          .toIndexedSeq
      )

    def records(from: Long, to: Long): IndexedSeq[TxnRecord] = (from to to).map(record)

    /** The rows at version `v`, in key order */
    def rows(v: Long): List[(Bytes, Bytes)] = records(1, v)
      .flatMap(_.writes)
      .foldLeft(Map.empty[Bytes, Option[Bytes]])((m, w) => m.updated(w.key, w.value))
      .collect { case (k, Some(x)) =>
        k -> x
      }
      .toList
      .sortBy(_._1)

    def entries(from: Long, to: Long): Seq[Versioned] =
      val m = Memtable()
      records(from, to).foreach(r => r.writes.foreach(w => m.put(w.key, r.version, w.value)))
      m.entries.toSeq

  end History

  /** What must survive a crash */
  private class Progress(var acked: Long = 0, var horizon: Long = 0, var merges: Int = 0)

  /** Opens the store, checks what it reads, and then works on it until it crashes or `steps` end */
  private def live(fs: SimFileSystem, h: History, p: Progress, rng: Random, steps: Int): Unit =
    val log = SegmentCommitLog(logs, segmentBytes = 2048, fs = fs, preallocateBytes = 256)
    def work(log: SegmentCommitLog, lsm: LsmStore): Unit =
      log.readFrom(lsm.flushedVersion + 1).foreach(r => lsm.apply(Seq(r)))
      var version = lsm.flushedVersion.max(log.lastVersion)
      (version >= p.acked) shouldBe true
      def check(v: Long): Unit = lsm.scan(Bytes.empty, None, v).toList shouldBe h.rows(v)
      check(version)
      check(p.horizon + rng.nextLong(version - p.horizon + 1))
      p.acked = version
      for _ <- 0 until steps do
        val records = h.records(version + 1, version + 1 + rng.nextInt(3))
        log.append(records)
        lsm.apply(records)
        version = records.last.version
        p.acked = version
        if rng.nextInt(4) == 0 && lsm.freezeIfAbove(0) then
          lsm.flushOldest().foreach(v => log.truncateBefore(v + 1))
        val runs = lsm.current.runs.size
        if runs > 1 && rng.nextInt(6) == 0 then
          p.horizon = p.horizon + rng.nextLong(version - p.horizon + 1)
          val from = rng.nextInt(runs - 1)
          lsm.merge(from until from + 2 + rng.nextInt(runs - from - 1), p.horizon)
          p.merges += 1
      check(version)

    end work

    try
      val lsm = LsmStore.open(dir, BlockCache(4096), maxFileBytes = 400, fs = fs)
      try work(log, lsm)
      finally lsm.close()
    finally
      log.close()

  end live

  /** A disk on which the manifest can't be saved while `failing` */
  private class ManifestFailures extends SimFileSystem(Random(0), crashRate = 0, keepUnsynced = 0):
    @volatile
    var failing = false

    override def atomicReplace(source: IOPath, target: IOPath): Unit =
      if failing && target.fileName == LsmStore.manifestName then
        throw wvlet.uni.io.IOOperationException("injected rename failure")
      super.atomicReplace(source, target)

  private def crashes(fs: SimFileSystem)(body: => Unit): Unit =
    fs.armed = true
    try
      body
    catch
      case _: SimCrash =>
        ()
    fs.armed = false
    fs.crash()

  test("should keep every acknowledged commit through crashes in flushes and compactions") {
    var merges   = 0
    var injected = 0
    (0 until 200).foreach { seed =>
      val rng = Random(seed)
      val fs  = SimFileSystem(rng, crashRate = 0.01, keepUnsynced = 0.5)
      val h   = History(seed)
      val p   = Progress()
      (0 until 4).foreach(_ => crashes(fs)(live(fs, h, p, rng, 60)))
      live(fs, h, p, rng, 10)
      fs.openHandles shouldBe 0
      merges += p.merges
      injected += fs.injectedCrashes
    }
    (merges > 1000) shouldBe true
    (injected > 400) shouldBe true
  }

  test("should let go of merged runs after a manifest that could not be saved") {
    val fs             = ManifestFailures()
    val h              = History(1)
    val lsm            = LsmStore.open(dir, BlockCache(4096), fs = fs)
    def flush(v: Long) =
      lsm.apply(h.records(v, v))
      lsm.freezeIfAbove(0)
      lsm.flushOldest()
    def runFiles: Int = fs.list(dir).count(_.fileName.endsWith(RunFile.suffix))
    (1L to 3L).foreach(flush)
    fs.failing = true
    intercept[Exception](lsm.compact(3))
    // The manifest on disk still names the three runs
    runFiles shouldBe 4
    lsm.scan(Bytes.empty, None, 3).toList shouldBe h.rows(3)
    fs.failing = false
    flush(4)
    runFiles shouldBe 2
    lsm.scan(Bytes.empty, None, 4).toList shouldBe h.rows(4)
    lsm.close()
    fs.openHandles shouldBe 0
  }

  test("should keep the log's records until the manifest names their run") {
    val fs     = ManifestFailures()
    val config = OltpConfig().withMemtableBytes(2000)
    def open() = OltpStore(
      config,
      SegmentCommitLog(logs, segmentBytes = 512, fs = fs, preallocateBytes = 64),
      LsmStore.open(dir, BlockCache(4096), fs = fs)
    )
    def key(i: Int)                     = Bytes(f"${i}%03d")
    def rows(s: OltpStore): Seq[String] =
      val t = s.begin()
      try t.scanPrefix(Bytes.empty).map((k, _) => k.utf8).toList
      finally t.close()
    val store = open()
    for i <- 1 to 60 do
      val t = store.begin()
      t.put(key(i), Bytes("x" * 200))
      t.commit()
      // The first commit saves the manifest, which has to say that the store has marks
      fs.failing = true
    // Moving a pin truncates the log, after the failed flushes on the same thread
    store.pin("mirror", 60)
    store.close()
    // A restart, not a power loss, which could bring deleted segments back.
    // Opens although the replay can't flush either
    val reopened = open()
    rows(reopened) shouldBe (1 to 60).map(key(_).utf8)
    reopened.close()
    fs.failing = false
    val last = open()
    rows(last) shouldBe (1 to 60).map(key(_).utf8)
    last.close()
    fs.openHandles shouldBe 0
  }

  test("should not log a mark that the manifest doesn't tell older builds about") {
    val fs     = ManifestFailures()
    def open() = OltpStore(
      OltpConfig(),
      SegmentCommitLog(logs, segmentBytes = 512, fs = fs, preallocateBytes = 64),
      LsmStore.open(dir, BlockCache(4096), fs = fs)
    )
    fs.failing = true
    val store = open()
    val t     = store.begin()
    t.put(Bytes("a"), Bytes("1"))
    intercept[Exception](t.commit())
    try
      store.close()
    catch
      case NonFatal(_) =>
        ()
    fs.failing = false
    val last = open()
    last.currentVersion shouldBe 0L
    last.close()
  }

  test("should convert an older store through crashes") {
    (0 until 200).foreach { seed =>
      val rng = Random(seed)
      val fs  = SimFileSystem(rng, crashRate = 0.05, keepUnsynced = 0.5)
      val h   = History(seed)
      fs.createDirectory(dir)
      OldRunFiles.write(dir / "run-1.sst", 10, h.entries(1, 10), fs)
      OldRunFiles.write(dir / "run-2.sst", 25, h.entries(11, 25), fs)
      OldRunFiles.write(dir / "run-3.sst", 30, h.entries(26, 30), fs)
      OldRunFiles.writeManifest(dir, 30, Seq("run-3.sst", "run-2.sst", "run-1.sst"), fs)
      Seq(dir, IOPath.parse("/store"), IOPath.parse("/")).foreach(fs.syncDirectory)
      val p = Progress(acked = 30)
      // The log starts after the runs, as an older store's does
      (0 until 3).foreach { _ =>
        crashes(fs) {
          LsmStore.open(dir, BlockCache(4096), maxFileBytes = 400, fs = fs).close()
        }
      }
      live(fs, h, p, rng, 10)
      fs.list(dir).filter(_.fileName.endsWith(".sst")) shouldBe Nil
    }
  }

end RunCrashTest
