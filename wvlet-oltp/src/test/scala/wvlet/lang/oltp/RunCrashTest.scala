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

  private def crashes(fs: SimFileSystem, powerLoss: Boolean = true)(body: => Unit): Unit =
    fs.armed = true
    try
      body
    catch
      case _: SimCrash =>
        ()
    fs.armed = false
    if powerLoss then
      fs.crash()
    else
      fs.restart()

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

  test("should keep every acknowledged commit when a kill comes before the power loss") {
    (0 until 200).foreach { seed =>
      val rng = Random(seed)
      val fs  = SimFileSystem(rng, crashRate = 0.02, keepUnsynced = 0.5)
      val h   = History(seed)
      val p   = Progress()
      (0 until 8).foreach { i =>
        // The kills leave names that only the OS has, which the next process builds on
        crashes(fs, powerLoss = i % 2 == 1)(live(fs, h, p, rng, 40))
      }
      live(fs, h, p, rng, 10)
      fs.openHandles shouldBe 0
    }
  }

  test("should open with a durable manifest after a kill between its rename and its sync") {
    (0 until 50).foreach { seed =>
      var dying = false
      var saved = false
      val fs    =
        new SimFileSystem(Random(seed), crashRate = 0, keepUnsynced = 0.5):
          override def atomicReplace(source: IOPath, target: IOPath): Unit =
            super.atomicReplace(source, target)
            saved = target.fileName == LsmStore.manifestName

          override def syncDirectory(path: IOPath): Unit =
            if dying && saved then
              throw SimCrash("killed before the manifest's sync")
            super.syncDirectory(path)
      val h      = History(seed)
      def open() = LsmStore.open(dir, BlockCache(4096), fs = fs)
      val lsm    = open()
      (1L to 3L).foreach { v =>
        lsm.apply(h.records(v, v))
        lsm.freezeIfAbove(0)
        lsm.flushOldest()
      }
      saved = false
      dying = true
      intercept[SimCrash](lsm.compact(3))
      dying = false
      lsm.close()

      // The next process deletes the runs that the merged one replaced
      open().close()
      fs.crash()
      val last = open()
      last.flushedVersion shouldBe 3L
      last.scan(Bytes.empty, None, 3).toList shouldBe h.rows(3)
      last.close()
    }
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

  test("should call runs that can't be read corrupted, and a failing disk not") {
    def opened(break: SimFileSystem => Unit): Throwable =
      val fs  = SimFileSystem(Random(0), crashRate = 0, keepUnsynced = 0)
      val lsm = LsmStore.open(dir, BlockCache(4096), fs = fs)
      lsm.apply(History(1).records(1, 3))
      lsm.freezeIfAbove(0)
      lsm.flushOldest()
      lsm.close()
      break(fs)
      val e = intercept[Throwable](LsmStore.open(dir, BlockCache(4096), fs = fs))
      fs.openHandles shouldBe 0
      e
    val manifest                         = dir / LsmStore.manifestName
    def runOf(fs: SimFileSystem): IOPath =
      fs.list(dir).find(_.fileName.endsWith(RunFile.suffix)).get
    def write(fs: SimFileSystem, path: IOPath, bytes: Array[Byte]): Unit = fs.writeBytes(
      path,
      bytes,
      wvlet.uni.io.WriteMode.Create
    )
    Seq[SimFileSystem => Unit](
      write(_, manifest, Array.emptyByteArray),
      write(_, manifest, "wvlet-oltp-runs 2\n".getBytes),
      // Of a later build
      write(_, manifest, "wvlet-oltp-runs 99\n3\n".getBytes),
      write(_, manifest, Array[Byte](-1, -2, 0, 10, -3)),
      fs => fs.delete(runOf(fs)),
      fs => write(fs, runOf(fs), "short".getBytes),
      fs => write(fs, runOf(fs), Array.fill[Byte](4096)(7))
    ).foreach { break =>
      opened(break) match
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
        case e =>
          fail(s"Not reported as corrupted: ${e}")
    }
    // A folder in place of the file fails like a disk
    val e = opened { fs =>
      fs.delete(manifest)
      fs.createDirectory(manifest)
    }
    e.isInstanceOf[java.io.IOException] shouldBe true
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

  /** The states that a store with two large transactions goes through, and how far it came */
  private class LargeWork(fs: SimFileSystem):
    private def key(i: Int): Bytes        = Bytes(f"key-${i}%03d")
    var states: Vector[Map[Bytes, Bytes]] = Vector(Map.empty)
    var acked: Int                        = 0

    def open(): OltpStore =
      val s = OltpStore(
        OltpConfig().withMemtableBytes(600).withMergeWidth(2),
        SegmentCommitLog(logs, segmentBytes = 512, fs = fs, preallocateBytes = 64),
        LsmStore.open(dir, BlockCache(4096), maxFileBytes = 1000, fs = fs)
      )
      s.memory.spillBytes = 1500
      s

    def rows(s: OltpStore): Map[Bytes, Bytes] =
      val t = s.begin(Isolation.SI)
      try t.scan(Bytes.empty).toMap
      finally t.close()

    private def commit(s: OltpStore, writes: Seq[(Int, Option[String])]): Unit =
      val t = s.begin(Isolation.SI)
      try
        writes.foreach {
          case (i, Some(v)) =>
            t.put(key(i), Bytes(v))
          case (i, None) =>
            t.delete(key(i))
        }
        states :+=
          writes.foldLeft(states.last) {
            case (m, (i, Some(v))) =>
              m.updated(key(i), Bytes(v))
            case (m, (i, None)) =>
              m.removed(key(i))
          }
        t.commit()
        acked = states.size - 1
      finally
        t.close()

    private def in(body: OltpStore => Unit): Unit =
      val s = open()
      try
        body(s)
        s.close()
      finally
        try
          s.close()
        catch
          case NonFatal(_) =>
            ()
        // A thread of the dead process must not write to the disk of the next one
        while !s.hasStopped do
          Thread.sleep(1)

    def run(): Unit =
      in { s =>
        commit(s, (0 until 5).map(i => i * 7 -> Some("small")))
        commit(s, (0 until 30).map(i => i -> Option.when(i % 5 > 0)(s"a${i}")))
        (0 until 5).foreach(i => commit(s, Seq(i -> Some("b" * 100))))
      }
      in { s =>
        commit(s, (20 until 50).map(i => i -> Option.when(i % 4 > 0)(s"c${i}")))
        commit(s, Seq(21 -> Some("d")))
      }

  end LargeWork

  test("should keep a large transaction whole when the power fails at any write") {
    def disk(seed: Int, keepUnsynced: Double) = SimFileSystem(Random(seed), 0, keepUnsynced)
    val whole                                 = disk(0, 0)
    val all                                   = LargeWork(whole)
    all.run()
    // The number of changes differs a little between runs, since flushes run beside commits
    val last       = whole.changes + 20
    var unfinished = 0
    val seenCrash  = scala.collection.mutable.Set.empty[Int]
    (1 to last).foreach { at =>
      for
        keep <- Seq(0.0, 0.5, 1.0)
        seed <- 0 until 3
      do
        val fs   = disk(at * 10 + seed, keep)
        val work = LargeWork(fs)
        fs.crashAtChange = Some(at)
        try
          work.run()
        catch
          case NonFatal(_) =>
            ()
        fs.crashAtChange = None
        if fs.injectedCrashes > 0 then
          seenCrash += at
        fs.crash()
        (0 until 2).foreach { _ =>
          val s   = work.open()
          val now = work.rows(s)
          val i   = work.states.lastIndexOf(now)
          if i < work.acked then
            fail(s"change ${at}, keep ${keep}, seed ${seed}: state ${i} after ${work.acked}")
          if i < work.states.size - 1 then
            unfinished += 1
          // What was read must stay
          work.acked = i
          s.close()
          while !s.hasStopped do
            Thread.sleep(1)
        }
    }
    (1 to whole.changes - 20).filterNot(seenCrash) shouldBe Nil
    (unfinished > 0) shouldBe true
  }

end RunCrashTest
