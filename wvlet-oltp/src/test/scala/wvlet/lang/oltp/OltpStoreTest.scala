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

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

class OltpStoreTest extends UniTest:
  private def k(s: String) = Bytes(s)

  test("should read committed writes in later transactions") {
    val store = OltpStore.inMemory()
    val t1    = store.begin()
    t1.put(k("a"), k("1"))
    t1.put(k("b"), k("2"))
    t1.get(k("a")).map(_.utf8) shouldBe Some("1")
    val v = t1.commit()
    v shouldBe 1L
    val t2 = store.begin()
    t2.readVersion shouldBe 1L
    t2.get(k("a")).map(_.utf8) shouldBe Some("1")
    t2.delete(k("a"))
    t2.commit() shouldBe 2L
    store.get(k("a"), 1).map(_.utf8) shouldBe Some("1")
    store.get(k("a"), 2) shouldBe None
    store.close()
  }

  test("should read a fixed snapshot while others commit") {
    val store  = OltpStore.inMemory()
    val writer = store.begin()
    writer.put(k("x"), k("old"))
    writer.commit()
    val reader = store.begin()
    val w2     = store.begin()
    w2.put(k("x"), k("new"))
    w2.put(k("y"), k("new"))
    w2.commit()
    reader.get(k("x")).map(_.utf8) shouldBe Some("old")
    reader.get(k("y")) shouldBe None
    reader.commit() shouldBe reader.readVersion
    store.close()
  }

  test("should keep refusing an expired version after a compaction that saw a snapshot of it") {
    val store = OltpStore.inMemory()
    (1 to 3).foreach { i =>
      val t = store.begin()
      t.put(k("x"), k(s"${i}"))
      t.commit()
    }
    store.compact()
    def statusOfOld = intercept[WvletLangException](store.beginAt(1)).statusCode
    statusOfOld shouldBe StatusCode.VERSION_EXPIRED
    // As beginAt does before it checks the version
    store.snapshots.open(1)
    store.compact()
    store.snapshots.close(1)
    statusOfOld shouldBe StatusCode.VERSION_EXPIRED
    store.close()
  }

  test("should merge own writes into scans and stop at the limit") {
    val store = OltpStore.inMemory()
    val t1    = store.begin()
    Seq("p/1", "p/2", "p/3", "q/1").foreach(x => t1.put(k(x), k(x)))
    t1.commit()
    val t2 = store.begin()
    t2.delete(k("p/2"))
    t2.put(k("p/25"), k("new"))
    t2.scanPrefix(k("p/")).map(_._1.utf8) shouldBe Seq("p/1", "p/25", "p/3")
    t2.scanPrefix(k("p/"), limit = 2).map(_._1.utf8) shouldBe Seq("p/1", "p/25")
    t2.rollback()
    intercept[WvletLangException] {
      t2.get(k("p/1"))
    }
    store.close()
  }

  test("should pass reads and writes to the commit check and reject what it rejects") {
    var seen               = List.empty[CommitRequest]
    val check: CommitCheck =
      (req, _) =>
        seen = req :: seen
        if req.writes.exists(_.key == k("bad")) then
          Some("rejected")
        else
          None
    val store = OltpStore.inMemory(check = Some(check))
    val t1    = store.begin()
    t1.get(k("a"))
    t1.scan(k("m"), Some(k("n")))
    t1.put(k("bad"), k("1"))
    val e = intercept[WvletLangException] {
      t1.commit()
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    seen.head.pointReads shouldBe IndexedSeq(k("a"))
    seen.head.rangeReads shouldBe IndexedSeq(KeyRange(k("m"), Some(k("n"))))
    store.currentVersion shouldBe 0L
    val t2 = store.begin()
    t2.put(k("good"), k("1"))
    t2.commit() shouldBe 1L
    store.stats.aborts shouldBe 1L
    store.close()
  }

  test("should refuse a transaction that is too large for the log, and go on with others") {
    val dir   = OltpTestDirs.newDir("large-commit")
    val store = OltpStore.open(dir)
    store.maxTransactionBytes = 1000
    def put(rows: Int): Long =
      val t = store.begin()
      (0 until rows).foreach(i => t.put(k(s"row${i}"), k("v" * 100)))
      t.commit()
    val e = intercept[WvletLangException](put(10))
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "more than the 1000 bytes"
    store.hasFailed shouldBe false
    put(5) shouldBe 1L
    store.close()
    val reopened = OltpStore.open(dir)
    reopened.currentVersion shouldBe 1L
    reopened.close()
  }

  test("should stop a transaction that takes too much memory before it commits") {
    val source = OltpStore.inMemory()
    val limit  = source.memory.limit
    // Leaves 3 MB for the transactions below
    source.memory.take(limit - (3L << 20)) shouldBe true
    val value                  = Bytes.wrap(new Array[Byte](1 << 20))
    def refused(body: => Unit) =
      intercept[WvletLangException](body).statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    val large = source.begin()
    refused((0 until 10).foreach(i => large.put(k(s"row${i}"), value)))
    // Also when the caller goes on after the error
    refused(large.put(k("small"), k("1")))
    refused(large.commit())
    source.currentVersion shouldBe 0L

    // It gave its memory back, also before it is closed
    val next = source.begin()
    (0 until 2).foreach(i => next.put(k(s"row${i}"), value))
    // Writing a key again replaces its value
    (0 until 20).foreach(_ => next.put(k("row0"), value))
    next.commit() shouldBe 1L
    large.close()
    source.memory.used shouldBe limit - (3L << 20)

    // Reads count, too, but only a serializable transaction that writes needs them
    def readMany(t: Transaction) = (0 until 100000).foreach(i => t.get(k(s"missing${i}")))
    val reader                   = source.begin(Isolation.SSI)
    readMany(reader)
    reader.get(k("row0")) shouldBe Some(value)
    refused(reader.put(k("a"), k("1")))
    val writer = source.begin(Isolation.SSI)
    writer.put(k("a"), k("1"))
    refused(readMany(writer))
    val snapshot = source.begin(Isolation.SI)
    readMany(snapshot)
    // Fits only if the reads don't count
    (0 until 2).foreach(i => snapshot.put(k(s"row${i}"), value))
    snapshot.commit() shouldBe 2L
    Seq(reader, writer).foreach(_.close())
    source.memory.used shouldBe limit - (3L << 20)
    source.close()
  }

  test("should append large commits in several groups") {
    def record(v: Long, bytes: Int) = TxnRecord(
      v,
      IndexedSeq(Write(k("key"), Some(k("v" * bytes))))
    )
    val groups  = java.util.concurrent.ConcurrentLinkedQueue[Seq[Long]]()
    val limit   = TxnRecordCodec.encodedSize(record(1, 100)) * 2
    val log     = MemoryCommitLog()
    val writer  = LogWriter(log, 1024, a => groups.add(a.records.map(_.version)), limit)
    val records = Seq(100, 100, 1000, 100, 100, 100)
      .zipWithIndex
      .map((bytes, i) => record(i + 1, bytes))
    // Before it starts, so that all of them wait together
    records.foreach(writer.add)
    writer.stop()
    writer.start()
    writer.join()
    groups.asScala.toSeq shouldBe Seq(Seq(1L, 2L), Seq(3L), Seq(4L, 5L), Seq(6L))
    log.lastVersion shouldBe 6L
  }

  test("should group concurrent commits into fewer log appends") {
    val dir     = OltpTestDirs.newDir("group")
    val store   = OltpStore.open(dir)
    val clients = 16
    val perEach = 50
    val pool    = Executors.newFixedThreadPool(clients)
    (0 until clients).foreach { c =>
      pool.execute { () =>
        (0 until perEach).foreach { i =>
          val t = store.begin()
          t.put(k(f"c${c}%02d/${i}%03d"), k(s"${i}"))
          t.commit()
        }
      }
    }
    pool.shutdown()
    pool.awaitTermination(1, TimeUnit.MINUTES) shouldBe true
    val stats = store.stats
    stats.commits shouldBe (clients * perEach).toLong
    store.currentVersion shouldBe (clients * perEach).toLong
    debug(s"${stats.commits} commits in ${stats.groups} groups")
    store.close()
    val reopened = OltpStore.open(dir)
    reopened.currentVersion shouldBe (clients * perEach).toLong
    reopened.scan(KeyRange(k("c00/"), Some(k("c01/"))), reopened.currentVersion).size shouldBe
      perEach
    reopened.close()
  }

  test("should recover from runs and the log after flushes and compactions") {
    val dir    = OltpTestDirs.newDir("recover")
    val config = OltpConfig().withMemtableBytes(2000).withMergeWidth(2)
    val store  = OltpStore.open(dir, config)
    val old    = store.begin()
    (1 to 200).foreach { i =>
      val t = store.begin()
      t.put(k(f"key${i % 20}%02d"), k(s"${i}"))
      t.commit()
    }
    // A snapshot open from before the writes still sees nothing
    old.get(k("key01")) shouldBe None
    old.rollback()
    store.close()
    val reopened = OltpStore.open(dir, config)
    reopened.currentVersion shouldBe 200L
    (reopened.stats.lsm.flushedVersion > 0L) shouldBe true
    val t = reopened.begin()
    t.get(k("key01")).map(_.utf8) shouldBe Some("181")
    t.scanPrefix(k("key")).size shouldBe 20
    t.rollback()
    reopened.close()
  }

  test("should refuse reads past the committed version") {
    val store = OltpStore.inMemory()
    intercept[WvletLangException] {
      store.get(k("a"), 1)
    }
    store.close()
  }

  test("should stop taking commits when the commit check throws") {
    val store = OltpStore.inMemory(check = Some((_, _) => throw IllegalStateException("boom")))
    val t     = store.begin()
    t.put(k("a"), k("1"))
    intercept[IllegalStateException] {
      t.commit()
    }
    val t2 = store.begin()
    t2.put(k("b"), k("1"))
    intercept[WvletLangException] {
      t2.commit()
    }
    store.close()
  }

  test("should return nothing for an empty scan range") {
    val store = OltpStore.inMemory()
    val t     = store.begin()
    t.put(k("a"), k("1"))
    t.scan(k("b"), Some(k("a"))) shouldBe IndexedSeq.empty
    t.rollback()
    store.close()
  }

  for iso <- Isolation.values do
    test(s"should not lose concurrent increments under ${iso}") {
      val store   = OltpStore.inMemory(OltpConfig().withIsolation(iso))
      val clients = 8
      val each    = 50
      val retries = java.util.concurrent.atomic.AtomicLong(0)
      val pool    = Executors.newFixedThreadPool(clients)
      (0 until clients).foreach { _ =>
        pool.execute { () =>
          (0 until each).foreach { _ =>
            var done = false
            while !done do
              val t = store.begin()
              val n = t.get(k("counter")).map(Bytes.readLong(_, 0)).getOrElse(0L)
              t.put(k("counter"), Bytes.ofLong(n + 1))
              try
                t.commit()
                done = true
              catch
                case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                  retries.incrementAndGet()
          }
        }
      }
      pool.shutdown()
      pool.awaitTermination(1, TimeUnit.MINUTES) shouldBe true
      store.get(k("counter"), store.currentVersion).map(Bytes.readLong(_, 0)) shouldBe
        Some((clients * each).toLong)
      store.stats.aborts shouldBe retries.get()
      store.close()
    }

  end for

  test("should reject read versions from before a restart") {
    val dir   = OltpTestDirs.newDir("restart-rv")
    val store = OltpStore.open(dir)
    (1 to 3).foreach { i =>
      val t = store.begin()
      t.put(k("a"), k(s"${i}"))
      t.commit()
    }
    store.close()
    val reopened = OltpStore.open(dir)
    val old      = reopened.beginAt(1)
    old.get(k("a"))
    old.put(k("b"), k("x"))
    val e = intercept[WvletLangException] {
      old.commit()
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    val t = reopened.begin()
    t.get(k("a"))
    t.put(k("b"), k("y"))
    t.commit() shouldBe 4L
    reopened.close()
  }

  test("should make commits wait for flushes, and serve reads meanwhile and after a restart") {
    val dir    = OltpTestDirs.newDir("behind")
    val config = OltpConfig()
      .withMemtableBytes(2000)
      .withMaxFrozenMemtables(1)
      .withMergeWidth(2)
      .withBufferBytes(20000)
    val store = OltpStore.open(dir, config)
    // One group may freeze a memtable after the check, so at most two wait
    for i <- 0 until 400 do
      val t = store.begin()
      t.put(k(f"r${i % 150}%04d"), Bytes(s"${i}-" + "x" * 1000))
      t.commit()
      (store.stats.lsm.frozen.size <= 2) shouldBe true
    def check(s: OltpStore): Unit =
      val t = s.begin()
      try
        t.scanPrefix(k("r")).map((_, v) => v.utf8.takeWhile(_ != '-').toInt).sorted shouldBe
          (250 until 400)
      finally t.close()
    check(store)
    store.close()
    val reopened = OltpStore.open(dir, config)
    check(reopened)
    (reopened.stats.buffer.misses > 0) shouldBe true
    reopened.close()
  }

  test("should reject a merge of fewer than two runs") {
    val e = intercept[WvletLangException] {
      OltpStore.inMemory(OltpConfig().withMergeWidth(1))
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should free the space of deleted rows") {
    val store = OltpStore.open(
      OltpTestDirs.newDir("deletes"),
      OltpConfig().withMemtableBytes(20000)
    )
    def write(value: Option[Bytes]): Unit =
      for i <- 0 until 200 do
        val t = store.begin()
        value.fold(t.delete(k(f"d${i}%04d")))(t.put(k(f"d${i}%04d"), _))
        t.commit()
    write(Some(Bytes("x" * 1000)))
    write(None)
    write(None)
    write(None)
    val deadline    = System.currentTimeMillis() + 10000
    def bytes: Long = store.stats.lsm.runs.map(_.bytes).sum
    while bytes > 50000 && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    (bytes <= 50000) shouldBe true
    store.close()
  }

  test("should flush while it replays a log larger than a memtable") {
    val dir   = OltpTestDirs.newDir("replay")
    val store = OltpStore.open(dir)
    // Its run outweighs the later ones, so no merge in the background changes their number
    val large = store.begin()
    for i <- 0 until 400 do
      large.put(k(s"large${i}"), Bytes("x" * 1000))
    large.commit()
    for i <- 0 until 100 do
      val t = store.begin()
      t.put(k(f"r${i % 60}%02d"), Bytes(s"${i}-" + "x" * 1000))
      t.commit()
    store.stats.runs shouldBe 0
    store.close()
    val reopened = OltpStore.open(dir, OltpConfig().withMemtableBytes(20000).withMergeWidth(100))
    (reopened.stats.runs > 3) shouldBe true
    (reopened.stats.lsm.active.sizeBytes < 20000) shouldBe true
    reopened.stats.lsm.frozen shouldBe Vector.empty
    reopened.currentVersion shouldBe 101L
    val t = reopened.begin()
    t.scanPrefix(k("r")).map((_, v) => v.utf8.takeWhile(_ != '-').toInt).sorted shouldBe
      (40 until 100)
    t.close()
    reopened.close()
  }

  test("should refuse a log that starts after the runs end") {
    val dir   = OltpTestDirs.newDir("gap")
    val store = OltpStore.open(dir)
    store.close()
    val log = SegmentCommitLog(dir / "log")
    log.append((5L to 6L).map(v => TxnRecord(v, IndexedSeq(Write(k("a"), Some(Bytes("x")))))))
    log.close()
    intercept[WvletLangException](OltpStore.open(dir)).statusCode shouldBe
      StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should keep a limited number of bytes of recent records for replicas") {
    val checkpoints = CheckpointStore(MemoryObjectStore(), ObjectUri("test", "tail"))
    val store       = OltpStore.inMemory(
      OltpConfig().withTailBytes(20000),
      checkpoints = Some(checkpoints)
    )
    for i <- 1 to 50 do
      val t = store.begin()
      t.put(k(s"r${i}"), Bytes("x" * 1000))
      t.commit()
    // About 1,170 bytes each
    (store.tailSize > 10 && store.tailSize <= 20) shouldBe true
    // Older records come from the log
    store.tailFrom(1, 1000).map(_.map(_.version)) shouldBe Some(1L to 50L)
    store.tailFrom(45, 1000).map(_.map(_.version)) shouldBe Some(45L to 50L)
    // An answer has at least one record, however large
    store.tailFrom(1, 1000, maxBytes = 1).map(_.map(_.version)) shouldBe Some(Seq(1L))
    store.tailFrom(45, 1000, maxBytes = 2500).map(_.map(_.version)) shouldBe Some(45L to 47L)
    store.close()
  }

  test("should merge runs while commits keep the flushes busy") {
    val dir = OltpTestDirs.newDir("busy-flushes")
    val s   = OltpStore.open(dir, OltpConfig(memtableBytes = 1))
    try
      var most = 0
      (0 until 500).foreach { i =>
        val t = s.begin()
        t.put(Bytes(s"key-${i % 10}"), Bytes(s"${i}"))
        t.commit()
        most = most.max(s.stats.lsm.runs.size)
      }
      debug(s"At most ${most} runs")
      most < 100 shouldBe true
    finally
      s.close()
  }

end OltpStoreTest
