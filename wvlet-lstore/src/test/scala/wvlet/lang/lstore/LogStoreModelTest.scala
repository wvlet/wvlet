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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.CommitResult.*
import wvlet.lang.lstore.KeyValueLog.*
import wvlet.uni.test.UniTest

import java.io.IOException
import scala.util.Random

/** A storage that runs the next of `beforeLogPuts` before each put of a log record */
class RacingStorage(underlying: LogStorage) extends LogStorage:
  val beforeLogPuts = scala.collection.mutable.Queue.empty[() => Unit]

  override def read(path: String): Option[Array[Byte]] = underlying.read(path)
  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = underlying
    .list(prefix, after, limit)

  override def put(path: String, bytes: Array[Byte]): Unit = underlying.put(path, bytes)
  override def delete(path: String): Unit                  = underlying.delete(path)

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    if path.startsWith("log/") then
      if beforeLogPuts.nonEmpty then
        beforeLogPuts.dequeue()()
    underlying.putIfAbsent(path, bytes)

class LogStoreModelTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  test("should match a naive store at every seq under random transactions and races") {
    for seed <- 1 to 5 do
      val rand    = Random(seed)
      val mem     = newStorage()
      val racing  = RacingStorage(mem)
      val a       = Node(racing, "a")
      val b       = Node(mem, "b")
      val keys    = (0 until 8).map(i => s"k${i}")
      var txId    = 0
      val results = Seq.newBuilder[(LogTransaction, CommitResult)]

      def randomTx(node: Node): LogTransaction =
        txId += 1
        val ops = (0 until rand.between(1, 4)).map { _ =>
          val k = keys(rand.nextInt(keys.size))
          if rand.nextInt(4) == 0 then
            delete(k)
          else
            put(k, rand.nextInt(100).toLong)
        }
        val conds =
          if rand.nextBoolean() then
            Seq.empty
          else
            val k    = keys(rand.nextInt(keys.size))
            val seen = node.relation.at(node.state.appliedSeq).lookup(k)
            // Sometimes a stale or wrong guess, so that some transactions conflict
            val guess =
              if rand.nextInt(3) == 0 then
                Some(rand.nextInt(100).toLong)
              else
                seen
            Seq(expect(k, guess))
        tx(s"tx${txId}", ops, conds)

      for _ <- 0 until 60 do
        val group = (0 until rand.between(1, 6)).map(_ => randomTx(a))
        if rand.nextInt(3) == 0 then
          // b commits first, so a loses the race for the seq it read and must replay b's batch
          val other = (0 until rand.between(1, 3)).map(_ => randomTx(b))
          racing.beforeLogPuts += (() => results ++= other.zip(b.committer.submitAll(other)))
        results ++= group.zip(a.committer.submitAll(group))

      val log    = readLog(mem)
      val states = naiveStates(log)
      val last   = log.size.toLong
      a.follower.catchUp() shouldBe last
      b.follower.catchUp() shouldBe last
      val replayed = Node(mem, "replay")
      replayed.follower.catchUp() shouldBe last
      for
        seq  <- 0L to last;
        node <- Seq(a, b, replayed)
      do
        node.at(seq) shouldBe states(seq.toInt)

      // A probing reader, and a reader that adopts a root at each seq and reads only the batches
      // after it, with the earlier ones deleted
      val listed = Node(mem, "listed")
      listed.follower.catchUpProbing(maxWindow = 7) shouldBe last
      for root <- 0L to last by 9 do
        val tail = newStorage()
        mem
          .list("", limit = Int.MaxValue)
          .filterNot(p => LogStorage.isLogPath(p) && LogStorage.seqOf(p) <= root)
          .foreach(p => tail.putIfAbsent(p, mem.read(p).get))
        val adopted = Node(tail, "adopted")
        adopted
          .state
          .adopt(root, Long.MinValue)(
            adopted
              .relation
              .load(a.relation.entries.map((k, vs) => k -> rootVersions(vs, root)).toSeq)
          )
        adopted.follower.catchUpProbing(maxWindow = 5) shouldBe last
        for
          seq  <- 0L to last;
          node <- Seq(listed, adopted)
        do
          node.at(seq) shouldBe states(seq.toInt)

      val placed = log.flatMap((seq, batch) => batch.transactions.map(_.txId -> seq))
      placed.map(_._1).distinct.size shouldBe placed.size
      val seqOf = placed.toMap
      for (t, r) <- results.result() do
        r match
          case Committed(seq) =>
            seqOf.get(t.txId) shouldBe Some(seq)
          case Conflict(_) =>
            seqOf.get(t.txId) shouldBe None
          case Unknown(_, _) =>
            fail(s"No fault was injected, but ${t.txId} is unknown")
      a.committer.lostRaces > 0 shouldBe true
      results.result().exists(_._2.isInstanceOf[Conflict]) shouldBe true
  }

  // The versions of a key a root at `seq` holds: those added by then, with later removals undone
  private def rootVersions(vs: Seq[RowVersion[Long]], seq: Long): Seq[RowVersion[Long]] = vs
    .filter(_.addedSeq <= seq)
    .map(v =>
      if v.removedSeq > seq then
        v.copy(removedSeq = Long.MaxValue)
      else
        v
    )

  test("should fail an opening catch-up at a missing batch") {
    val mem  = newStorage()
    val node = Node(mem, "a")
    for i <- 1 to 3 do
      node.committer.submit(tx(s"t${i}", Seq(put("k", i.toLong))))
    mem.delete(LogStorage.logPath(2))
    val e = intercept[WvletLangException](Node(mem, "b").follower.catchUpProbing())
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should fail a catch-up that finds the log truncated past its seq") {
    val mem = newStorage()
    val a   = Node(mem, "a")
    // Checks the marks on every catch-up that finds no next batch
    val f = Follower(mem, LogState((_, _) => ()), gapCheckMillis = 0)
    for i <- 1 to 2 do
      a.committer.submit(tx(s"t${i}", Seq(put("k", i.toLong))))
    f.catchUp() shouldBe 2
    for i <- 3 to 5 do
      a.committer.submit(tx(s"t${i}", Seq(put("k", i.toLong))))
    // Truncation deleted batches this follower never read: a writer must not take seq 3
    LogTruncationMarks.put(mem, 5)
    mem.delete(LogStorage.logPath(3))
    mem.delete(LogStorage.logPath(4))
    val e = intercept[WvletLangException](f.catchUp())
    e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
    e.getMessage shouldContain "truncated"
    // An opening follower stops at the gap too
    val g = Follower(mem, LogState((_, _) => ()), gapCheckMillis = 0)
    intercept[WvletLangException](g.catchUpProbing()).statusCode shouldBe
      StatusCode.UNEXPECTED_STATE
  }

  test("should not take a truncated batch after an unchecked root as the head") {
    val mem = newStorage()
    val a   = Node(mem, "a")
    for i <- 1 to 8 do
      a.committer.submit(tx(s"t${i}", Seq(put("k", i.toLong))))
    // Truncation deleted 3 to 6, but this opener starts from an older root at 2 whose batch time
    // it doesn't know, as when the latest root can't be read
    LogTruncationMarks.put(mem, 7)
    (3 to 6).foreach(i => mem.delete(LogStorage.logPath(i)))
    val b = Node(mem, "b")
    b.state.adopt(2, Long.MinValue)(())
    val e = intercept[WvletLangException](b.follower.catchUpProbing())
    e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
    e.getMessage shouldContain "truncated"
  }

  test("should open and catch up a recent log without listing") {
    val mem     = newStorage()
    var lists   = 0
    val counted =
      new LogStorage:
        override def read(path: String)                        = mem.read(path)
        override def putIfAbsent(path: String, b: Array[Byte]) = mem.putIfAbsent(path, b)
        override def put(path: String, b: Array[Byte]): Unit   = mem.put(path, b)
        override def delete(path: String): Unit                = mem.delete(path)
        override def list(prefix: String, after: Option[String], limit: Int) =
          lists += 1
          mem.list(prefix, after, limit)
    val a = Node(counted, "a")
    for i <- 1 to 20 do
      a.committer.submit(tx(s"t${i}", Seq(put("k", i.toLong))))
    val b = Node(counted, "b")
    lists = 0
    b.follower.catchUpProbing() shouldBe 20
    a.committer.submit(tx("t21", Seq(put("k", 21L))))
    b.follower.catchUp() shouldBe 21
    lists shouldBe 0
  }

  test("should tell a truncated log from its head by the truncation marks, without listing") {
    val mem     = newStorage()
    var lists   = 0
    val counted =
      new LogStorage:
        override def read(path: String)                        = mem.read(path)
        override def putIfAbsent(path: String, b: Array[Byte]) = mem.putIfAbsent(path, b)
        override def put(path: String, b: Array[Byte]): Unit   = mem.put(path, b)
        override def delete(path: String): Unit                = mem.delete(path)
        override def list(prefix: String, after: Option[String], limit: Int) =
          lists += 1
          mem.list(prefix, after, limit)
    val a = Node(mem, "a")
    for i <- 1 to 8 do
      a.committer.submit(tx(s"t${i}", Seq(put("k", i.toLong))))
    LogTruncationMarks.put(mem, 4) shouldBe 1
    LogTruncationMarks.put(mem, 7) shouldBe 2
    (3 to 6).foreach(i => mem.delete(LogStorage.logPath(i)))
    // gapCheckMillis = 0: every missing batch is checked, as after a long idle time
    def follower(at: Long) =
      val f = Follower(counted, LogState((_, _) => ()), gapCheckMillis = 0)
      f.state.adopt(at, Long.MinValue)(())
      f
    val e = intercept[WvletLangException](follower(2).catchUpProbing())
    e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
    e.getMessage shouldContain "below 7"
    follower(6).catchUpProbing() shouldBe 8
    val head = follower(8)
    head.catchUp() shouldBe 8
    a.committer.submit(tx("t9", Seq(put("k", 9L))))
    head.catchUp() shouldBe 9
    lists shouldBe 0
  }

  test("should read a truncation mark back when its put reports no create") {
    val mem = newStorage()
    // An object store may report a conflict for a put that landed, or for one that didn't
    var outcomes = List(true, false)
    val flaky    =
      new LogStorage:
        override def read(path: String)                                      = mem.read(path)
        override def put(path: String, b: Array[Byte]): Unit                 = mem.put(path, b)
        override def delete(path: String): Unit                              = mem.delete(path)
        override def list(prefix: String, after: Option[String], limit: Int) = mem.list(
          prefix,
          after,
          limit
        )
        override def putIfAbsent(path: String, b: Array[Byte]) =
          outcomes match
            case landed :: rest =>
              outcomes = rest
              if landed then
                mem.putIfAbsent(path, b)
              false
            case Nil =>
              mem.putIfAbsent(path, b)
    LogTruncationMarks.put(flaky, 5) shouldBe 1
    LogTruncationMarks.put(flaky, 9) shouldBe 2
    LogTruncationMarks.readAfter(mem, LogTruncationMarks.Empty) shouldBe
      LogTruncationMarks.Seen(2, 9)
    mem.put(LogTruncationMarks.path(3), "99999999999999999999".getBytes("US-ASCII"))
    intercept[WvletLangException](LogTruncationMarks.readAfter(mem, LogTruncationMarks.Empty))
      .statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should validate a transaction against the earlier ones of its batch") {
    val n = Node(newStorage())
    val r = n
      .committer
      .submitAll(
        Seq(
          tx("t1", Seq(put("x", 1))),
          tx("t2", Seq(put("x", 2)), Seq(expect("x", None))),
          tx("t3", Seq(put("y", 3)), Seq(expect("x", Some(1))))
        )
      )
    r(0) shouldBe Committed(1)
    r(1) shouldMatch { case Conflict(_) =>
    }
    r(2) shouldBe Committed(1)
    n.at(1) shouldBe Map("x" -> 1L, "y" -> 3L)
  }

  test("should keep batch times strictly increasing when clocks stall or go back") {
    val storage = newStorage()
    val a       = Node(storage, "a", clock = () => 1000L)
    val b       = Node(storage, "b", clock = () => 500L)
    a.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    a.committer.submit(tx("t2", Seq(put("x", 2)))) shouldBe Committed(2)
    b.committer.submit(tx("t3", Seq(put("x", 3)))) shouldBe Committed(3)
    readLog(storage).map(_._2.timeMillis) shouldBe Seq(1000L, 1001L, 1002L)
  }

  test("should keep every version of a dropped and recreated key") {
    val n = Node(newStorage())
    n.committer.submit(tx("t1", Seq(put("x", 1))))
    n.committer.submit(tx("t2", Seq(delete("x"))))
    n.committer.submit(tx("t3", Seq(put("x", 3))))
    n.committer.submit(tx("t4", Seq(put("x", 4), delete("x"), put("x", 5))))
    (0L to 4L).map(n.relation.at(_).lookup("x")) shouldBe
      Seq(None, Some(1L), None, Some(3L), Some(5L))
    n.relation.versions("x").map(v => (v.addedSeq, v.removedSeq)) shouldBe
      Seq((1L, 2L), (3L, 4L), (4L, 4L), (4L, Long.MaxValue))
  }

  test("should stop replay at an unknown operation tag") {
    val mem = newStorage()
    mem.putIfAbsent(
      LogStorage.logPath(1),
      LogBatchCodec.encode(LogBatch("b", "c", 0, Seq(tx("t", Seq(LogOperation(99, Seq.empty))))))
    )
    val n = Node(mem)
    val e = intercept[WvletLangException](n.follower.catchUp())
    e.statusCode shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
    n.state.appliedSeq shouldBe 0L
    intercept[WvletLangException](n.follower.catchUp()).statusCode shouldBe
      StatusCode.UNEXPECTED_STATE
  }

  test("should resolve a dropped ack by reading the log") {
    val mem = newStorage()
    val n   = Node(FaultyLogStorage(mem, FaultPlan.scripted(None, Some(StorageFault.DropAck))))
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    readLog(mem).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"))
  }

  test("should put a batch again whose first put landed and failed") {
    val mem    = newStorage()
    val racing = RacingStorage(
      FaultyLogStorage(mem, FaultPlan.scripted(None, Some(StorageFault.DropAck)))
    )
    // The store may have failed to make the first one durable
    var puts = 0
    racing.beforeLogPuts ++= Seq.fill(5)(() => puts += 1)
    Node(racing).committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    puts shouldBe 2
  }

  test("should check a transaction again when its check could not read the storage") {
    val n        = Node(newStorage())
    var failures = 0
    var unread   = Set.empty[String]
    val c        = Committer(
      n.storage,
      n.follower,
      (base, earlier, t) =>
        if failures > 0 || unread.contains(t.txId) then
          failures -= 1
          throw IOException("Connection reset")
        n.rules.validate(base, earlier, t)
      ,
      backoff = CommitBackoff.none
    )
    def submit(i: Int) = c.submitAll(
      Seq(tx(s"a${i}", Seq(put("x", i))), tx(s"b${i}", Seq(put("y", i))))
    )
    failures = 2
    submit(1) shouldBe Seq(Committed(1), Committed(1))
    // One that can't be checked at all isn't written, and the other one is
    unread = Set("b2")
    val results = submit(2)
    results.head shouldBe Committed(2)
    results.last shouldMatch { case Conflict(_) =>
    }
    c.stoppedBy shouldBe None
  }

  test("should apply a committed batch again when what it needs could not be read") {
    val mem      = newStorage()
    var failures = 1
    var applied  = Seq.empty[Long]
    val state    = LogState(
      new LogApplier:
        override def apply(tx: LogTransaction, seq: Long): Unit = ()
        override def prepare(batch: LogBatch, seq: Long): Unit  =
          if failures > 0 then
            failures -= 1
            throw IOException("Connection reset")
        override def applyBatch(batch: LogBatch, seq: Long): Unit = applied :+= seq
    )
    val c = Committer(mem, Follower(mem, state), (_, _, _) => None, backoff = CommitBackoff.none)
    c.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    applied shouldBe Seq(1L)
    // As long as it can't be read, the batch is still in the log, and applied later
    failures = 10
    c.submit(tx("t2", Seq(put("x", 2)))) shouldBe Committed(2)
    applied shouldBe Seq(1L)
    c.submit(tx("t3", Seq(put("x", 3)))) shouldBe Committed(3)
    applied shouldBe Seq(1L, 2L, 3L)
  }

  test("should follow batches that were committed while a window of them was read") {
    val mem   = newStorage()
    val other = Node(mem, "other")
    var first = true
    val state = LogState((_, _) => ())
    // The window's first batch is read before the two commits, and the others after them
    val follower = Follower(
      mem,
      state,
      Some { paths =>
        val head = mem.read(paths.head)
        if first then
          first = false
          (1 to 2).foreach(i => other.committer.submit(tx(s"t${i}", Seq(put("x", i)))))
        head +: paths.tail.map(mem.read)
      }
    )
    follower.catchUpProbing() shouldBe 2
  }

  test("should put the same bytes again when a delayed put has not landed") {
    val mem    = newStorage()
    val faulty = FaultyLogStorage(mem, FaultPlan.scripted(None, Some(StorageFault.Delay)))
    val n      = Node(faulty)
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    faulty.releaseHeld()
    readLog(mem).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"))
  }

  test("should take its own delayed put that landed for a lost race") {
    val mem    = newStorage()
    val faulty = FaultyLogStorage(mem, FaultPlan.scripted(None, Some(StorageFault.Delay)))
    val racing = RacingStorage(faulty)
    val n      = Node(racing)
    // The delayed put lands right before the retry, which then finds log/1 taken
    racing.beforeLogPuts ++= Seq(() => (), () => faulty.releaseHeld())
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Committed(1)
    n.committer.lostRaces shouldBe 0L
    readLog(mem).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"))
  }

  test("should report unknown when the log can't be reached, and land at most once") {
    val mem    = newStorage()
    val faulty = FaultyLogStorage(
      mem,
      FaultPlan.scripted(
        None +: Some(StorageFault.Delay) +: Seq.fill(9)(Some(StorageFault.FailBefore))*
      )
    )
    val n = Node(faulty)
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Unknown("t1")
    faulty.releaseHeld()
    readLog(mem).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"))
    n.committer.submit(tx("t2", Seq(put("x", 2)))) shouldBe Committed(2)
  }

  test("should stop after a crash and report every later transaction unknown") {
    val mem = newStorage()
    val n   = Node(FaultyLogStorage(mem, FaultPlan.scripted(None, Some(StorageFault.CrashAfter))))
    n.committer.submit(tx("t1", Seq(put("x", 1)))) shouldBe Unknown("t1", n.committer.stoppedBy)
    n.committer.stoppedBy.isDefined shouldBe true
    n.committer.submit(tx("t2", Seq(put("x", 2)))) shouldBe Unknown("t2", n.committer.stoppedBy)
    readLog(mem).map(_._2.transactions.map(_.txId)) shouldBe Seq(Seq("t1"))
  }

end LogStoreModelTest
