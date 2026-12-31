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
import wvlet.lang.lstore.FaultPlan
import wvlet.lang.lstore.FaultyLogStorage
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.lang.lstore.StorageCall
import wvlet.lang.lstore.StorageFault
import wvlet.uni.test.UniTest

class ObjectCommitLogTest extends UniTest:
  private val content = "test/1"

  private def objectStorage(): LogStorage = ObjectLogStorage(MemoryObjectStore(), "s3://b/log/v1")

  private def storeOn(storage: LogStorage): OltpStore = OltpStore(
    OltpConfig(),
    ObjectCommitLog.open(storage, content),
    LsmStore.inMemory()
  )

  private def put(s: OltpStore, k: String, v: String): Long =
    val tx = s.begin()
    tx.put(Bytes(k), Bytes(v))
    tx.commit()

  private def all(s: OltpStore): Map[String, String] =
    val tx = s.begin()
    try tx.scan(Bytes.empty, None, Int.MaxValue).map((k, v) => k.utf8 -> v.utf8).toMap
    finally tx.rollback()

  private def record(v: Long): TxnRecord = TxnRecord(
    v,
    IndexedSeq(
      Write(Bytes(s"k${v}"), Some(Bytes(Array[Byte](0, -1, 127)))),
      Write(Bytes("d"), None)
    )
  )

  private def codeOf(body: => Any): StatusCode = intercept[WvletLangException](body).statusCode

  test("should read back everything committed after a restart on another host") {
    val storage = objectStorage()
    val a       = storeOn(storage)
    (1 to 40).foreach(i => put(a, s"k${i % 7}", s"v${i}") shouldBe i.toLong)
    val before = all(a)
    a.close()
    val b = storeOn(storage)
    try
      b.currentVersion shouldBe 40L
      all(b) shouldBe before
      put(b, "k0", "new") shouldBe 41L
    finally
      b.close()
  }

  test("should close a store with a checkpointed log on an interrupted thread") {
    // The wait for the checkpoint thread is short, so one round may miss it
    (1 to 20).foreach { _ =>
      val log   = ObjectCommitLog.open(MemoryLogStorage(), content, checkpointInterval = 1)
      val store = OltpStore(OltpConfig(), log, LsmStore.inMemory())
      put(store, "a", "1")
      Thread.currentThread().interrupt()
      try store.close()
      finally Thread.interrupted() shouldBe true
    }
  }

  test("should keep binary keys, values, and deletes as they are") {
    val storage = objectStorage()
    val rs      = (1L to 3L).map(record)
    val log     = ObjectCommitLog.open(storage, content)
    log.append(rs)
    val again = ObjectCommitLog.open(storage, content)
    again.readFrom(1).toSeq shouldBe rs
    again.format shouldBe log.format
    again.truncateBefore(3)
    again.readFrom(1).map(_.version).toSeq shouldBe Seq(3L)
    again.lastVersion shouldBe 3L
  }

  test("should stop a store whose log another one opened, and keep what it acknowledged") {
    val storage = objectStorage()
    val a       = storeOn(storage)
    put(a, "x", "a1")
    val b = storeOn(storage)
    try
      all(b) shouldBe Map("x" -> "a1")
      codeOf(put(a, "x", "a2")) shouldBe StatusCode.LOG_FENCED
      put(b, "y", "b1") shouldBe 2L
      // Stopped for good, not only for that commit
      intercept[WvletLangException](put(a, "x", "a3"))
      all(b) shouldBe Map("x" -> "a1", "y" -> "b1")
    finally
      a.close()
      b.close()
  }

  test("should tell a writer that writes nothing that another one took the log over") {
    val storage = objectStorage()
    val a       = ObjectCommitLog.open(storage, content)
    a.isOwned() shouldBe true
    a.append(IndexedSeq(record(1)))
    a.isOwned() shouldBe true
    val b = ObjectCommitLog.open(storage, content)
    a.isOwned() shouldBe false
    b.isOwned() shouldBe true
    b.append(IndexedSeq(record(2)))
    // Looking applied nothing of the other writer
    a.lastVersion shouldBe 1L
    a.isOwned() shouldBe false
    b.isOwned() shouldBe true
    codeOf(a.append(IndexedSeq(record(2)))) shouldBe StatusCode.LOG_FENCED
    a.isOwned() shouldBe false
  }

  test("should see the claim that follows an append whose answer was lost") {
    val mem  = MemoryLogStorage()
    var lose = false
    var down = false
    val a    = ObjectCommitLog.open(
      FaultyLogStorage(
        mem,
        (call, _) =>
          if lose && call == StorageCall.PutIfAbsent then
            down = true
            Some(StorageFault.DropAck)
          else
            Option.when(down)(StorageFault.FailBefore)
      ),
      content
    )
    lose = true
    intercept[Exception](a.append(IndexedSeq(record(1))))
    lose = false
    down = false
    a.isOwned() shouldBe true
    val b = ObjectCommitLog.open(mem, content)
    b.lastVersion shouldBe 1L
    a.isOwned() shouldBe false
    b.isOwned() shouldBe true
  }

  test("should not say who owns the log when it can't be read") {
    var down = false
    val log  = ObjectCommitLog.open(
      FaultyLogStorage(MemoryLogStorage(), (_, _) => Option.when(down)(StorageFault.FailBefore)),
      content
    )
    down = true
    intercept[Exception](log.isOwned())
    down = false
    log.isOwned() shouldBe true
  }

  test("should refuse a log of another content or layout, and leave it as it is") {
    val storage = objectStorage()
    ObjectCommitLog.open(storage, content).append(IndexedSeq(record(1)))
    def files  = storage.list("").map(p => p -> storage.read(p).get.toSeq)
    val before = files
    codeOf(ObjectCommitLog.open(storage, "test/2")) shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
    files shouldBe before
    val other = objectStorage()
    other.putIfAbsent("format.json", """{"version":2,"id":"x","content":"test/1"}""".getBytes)
    codeOf(ObjectCommitLog.open(other, content)) shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
  }

  test("should commit once when the answer to an append is lost") {
    val mem    = MemoryLogStorage()
    var lose   = false
    val faulty = FaultyLogStorage(
      mem,
      (call, _) =>
        Option.when(lose && call == StorageCall.PutIfAbsent) {
          lose = false
          StorageFault.DropAck
        }
    )
    val log = ObjectCommitLog.open(faulty, content)
    lose = true
    log.append(IndexedSeq(record(1)))
    log.append(IndexedSeq(record(2)))
    ObjectCommitLog.open(mem, content).readFrom(1).map(_.version).toSeq shouldBe Seq(1L, 2L)
  }

  test("should stop at an unknown outcome, and show at the next open that it landed") {
    val mem    = MemoryLogStorage()
    var down   = false
    var landed = false
    val faulty = FaultyLogStorage(
      mem,
      (call, _) =>
        // The outage starts as the put lands
        if !down then
          None
        else if landed then
          Some(StorageFault.FailBefore)
        else if call == StorageCall.PutIfAbsent then
          landed = true
          Some(StorageFault.DropAck)
        else
          None
    )
    val a = storeOn(faulty)
    put(a, "x", "1")
    down = true
    codeOf(put(a, "x", "2")) shouldBe StatusCode.INTERNAL_ERROR
    down = false
    intercept[WvletLangException](put(a, "x", "3"))
    a.close()
    val b = storeOn(mem)
    try all(b) shouldBe Map("x" -> "2")
    finally b.close()
  }

  test("should tell why the object store refused an append") {
    val objects = MemoryObjectStore()
    val storage = ObjectLogStorage(objects, "s3://b/log/v1")
    val log     = ObjectCommitLog.open(storage, content)
    objects.beforeRequest =
      (_, uri) =>
        if uri.key.contains("/log/") then
          throw StatusCode.PERMISSION_DENIED.newException("no PutObject")
    val e = intercept[WvletLangException](log.append(IndexedSeq(record(1))))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "no PutObject"
  }

  private val day = 24L * 3600 * 1000

  private def logSeqs(storage: LogStorage): Seq[Long] = storage
    .list("log/", limit = Int.MaxValue)
    .map(LogStorage.seqOf)

  private def openAt(storage: LogStorage, interval: Int, offset: Long = 0): ObjectCommitLog =
    ObjectCommitLog.open(
      storage,
      content,
      checkpointInterval = interval,
      clock = () => System.currentTimeMillis() + offset
    )

  private def storeAt(storage: LogStorage, interval: Int, offset: Long = 0): OltpStore = OltpStore(
    OltpConfig(),
    openAt(storage, interval, offset),
    LsmStore.inMemory()
  )

  // Puts and deletes over 7 keys
  private def change(s: OltpStore, i: Int): Unit =
    val tx = s.begin()
    if i % 5 == 0 then
      tx.delete(Bytes(s"k${i % 7}"))
    else
      tx.put(Bytes(s"k${i % 7}"), Bytes(s"v${i}"))
    tx.commit()

  // A log of 60 versions with several checkpoints, truncated by a writer five days later
  private def truncated(storage: LogStorage): Map[String, String] =
    val a = storeAt(storage, 10)
    // One at a time, as a checkpoint isn't started while another is written
    (1 to 50).foreach(change(a, _))
    a.close()
    logSeqs(storage).head shouldBe 1L
    // Opening for each few versions writes each checkpoint before the next is due
    (0 to 4).foreach { n =>
      val b = storeAt(storage, 1, 5 * day)
      (51 + n * 2 to 52 + n * 2).foreach(change(b, _))
      b.close()
    }
    (logSeqs(storage).head > 40L) shouldBe true
    val c = storeAt(storage, 1000, 5 * day)
    try all(c)
    finally c.close()

  test("should open from a checkpoint with the same rows, versions, and fencing") {
    val whole = objectStorage()
    val short = objectStorage()
    val end   = Seq(whole -> 1000, short -> 7).map { (storage, interval) =>
      val a = storeAt(storage, interval)
      try
        (1 to 40).foreach(change(a, _))
        HeldLog.eventually("no checkpoint is written") {
          interval == 1000 || storage.list("roots/").nonEmpty
        }
        val b = storeAt(storage, interval)
        try
          // The writer before is fenced also when its claim is older than the checkpoint
          codeOf(change(a, 41)) shouldBe StatusCode.LOG_FENCED
          change(b, 41)
          b.currentVersion shouldBe 41L
          all(b)
        finally
          b.close()
      finally
        a.close()
    }
    whole.list("roots/") shouldBe Nil
    short.list("roots/").nonEmpty shouldBe true
    end(1) shouldBe end(0)
    // The log is whole without its checkpoints
    short.list("roots/").foreach(short.delete)
    val again = storeOn(short)
    try all(again) shouldBe end(0)
    finally again.close()
  }

  test("should tell a reader of changes before the checkpoint that they expired") {
    val storage = objectStorage()
    val a       = storeAt(storage, 10)
    (1 to 20).foreach(change(a, _))
    a.close()
    val b = storeAt(storage, 1000)
    try
      codeOf(b.changes(0, 20)) shouldBe StatusCode.VERSION_EXPIRED
      codeOf(b.beginAt(1)) shouldBe StatusCode.VERSION_EXPIRED
      change(b, 21)
      b.changes(20, 21).map(_.version) shouldBe Seq(21L)
    finally
      b.close()
  }

  test("should delete covered objects after the grace period and keep every row") {
    val storage  = MemoryLogStorage()
    val expected = truncated(storage)
    val replayed = (1 to 60).foldLeft(Map.empty[String, String]) { (m, i) =>
      if i % 5 == 0 then
        m - s"k${i % 7}"
      else
        m.updated(s"k${i % 7}", s"v${i}")
    }
    expected shouldBe replayed
    storage.list("roots/0").size shouldBe 2
  }

  test("should tell an idle writer that another one took over the log and truncated it") {
    val storage = MemoryLogStorage()
    var offset  = 0L
    val idle    = ObjectCommitLog.open(
      storage,
      content,
      clock = () => System.currentTimeMillis() + offset
    )
    truncated(storage)
    offset = 5 * day
    codeOf(idle.append(IndexedSeq(record(1)))) shouldBe StatusCode.LOG_FENCED
  }

  test("should open a truncated log from the older checkpoint, or fail without any") {
    val storage  = MemoryLogStorage()
    val expected = truncated(storage)
    val roots    = storage.list("roots/0")
    storage.put(roots.last, Array[Byte](1, 2, 3))
    val a = storeAt(storage, 1000, 5 * day)
    try all(a) shouldBe expected
    finally a.close()
    storage.put(roots.head, Array[Byte](1, 2, 3))
    val before = logSeqs(storage)
    codeOf(openAt(storage, 1000, 5 * day)) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    logSeqs(storage) shouldBe before
  }

  test("should read a bounded number of objects at open") {
    // 5,000 jobs that change state three times, one commit per change, with a checkpoint almost due
    val changes                                        = 14998
    def reads(interval: Int): (Map[String, Long], Int) =
      val objects = MemoryObjectStore()
      val storage = ObjectLogStorage(objects, "s3://b/log/v1")
      val log     = openAt(storage, interval)
      (1 to changes).foreach { v =>
        val write = Write(Bytes(s"j/${v % 5000}"), Some(Bytes(s"state ${v}")))
        log.append(IndexedSeq(TxnRecord(v.toLong, IndexedSeq(write))))
        while log.isCheckpointing do
          Thread.sleep(1)
      }
      log.close()
      objects.resetRequests()
      val again = openAt(storage, 1000000)
      again.lastVersion shouldBe changes.toLong
      (objects.requests, again.checkpoint.fold(0)(_.writes.size))
    val (before, _)   = reads(1000000)
    val (after, rows) = reads(ObjectCommitLog.DefaultCheckpointInterval)
    info(s"Requests to open ${changes} versions without checkpoints: ${before}, with: ${after}")
    rows shouldBe 5000
    (before("get") > changes) shouldBe true
    (after("get") < 1500) shouldBe true
    after.getOrElse("list", 0L) shouldBe 0L
  }

  test("should lose no acknowledged version under faults, crashes, and takeovers") {
    var ackedInAll = 0
    var landedOnly = 0
    for seed <- 1 to 60 do
      val mem    = MemoryLogStorage()
      val rand   = scala.util.Random(seed)
      var acked  = Map.empty[Long, Long]
      var value  = 0L
      var faults = List.empty[FaultyLogStorage]
      // Half of the runs with checkpoints
      val interval =
        if seed % 2 == 0 then
          3
        else
          1000
      def tryOpen(gen: Int): Option[ObjectCommitLog] =
        val f = FaultyLogStorage(mem, FaultPlan.random(seed * 1000L + gen, crashRate = 0.01))
        faults ::= f
        try
          Some(openAt(f, interval))
        catch
          case _: Exception =>
            None
      // Two servers, each of which opens the log again once its store has stopped
      val logs = Array.fill(2)(Option.empty[ObjectCommitLog])
      for step <- 1 to 60 do
        val i = rand.nextInt(2)
        logs(i) match
          case Some(log) if rand.nextInt(12) > 0 =>
            val v = log.lastVersion + 1
            value += 1
            try
              log.append(
                IndexedSeq(TxnRecord(v, IndexedSeq(Write(Bytes.ofLong(value), Some(Bytes("x"))))))
              )
              (seed, v, acked.contains(v)) shouldBe (seed, v, false)
              acked += v -> value
            catch
              case _: WvletLangException =>
                log.close()
                logs(i) = None
          case _ =>
            logs(i).foreach(_.close())
            logs(i) = tryOpen(step)
      // No checkpoint is being written from here on
      logs.flatten.foreach(_.close())
      faults.foreach(_.releaseHeld())
      val opened = ObjectCommitLog.open(mem, content)
      val rows   = opened.checkpoint.toSeq ++ opened.readFrom(1)
      mem.list("roots/").foreach(mem.delete)
      val end = ObjectCommitLog.open(mem, content).readFrom(1).toIndexedSeq
      // From a checkpoint, the same rows (each version puts its own key)
      (seed, rows.flatMap(_.writes.map(_.key)).toSet) shouldBe
        (seed, end.flatMap(_.writes.map(_.key)).toSet)
      (seed, end.map(_.version)) shouldBe (seed, (1L to end.size.toLong))
      acked.foreach { (v, x) =>
        (seed, v, end(v.toInt - 1).writes.head.key) shouldBe (seed, v, Bytes.ofLong(x))
      }
      ackedInAll += acked.size
      // Versions whose writer never learned that they landed
      landedOnly += end.size - acked.size
    end for
    debug(s"acknowledged: ${ackedInAll}, landed without an answer: ${landedOnly}")
    (ackedInAll > 500) shouldBe true
    (landedOnly > 0) shouldBe true
  }

end ObjectCommitLogTest
