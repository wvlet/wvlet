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
import wvlet.lang.oltp.sim.SimFileSystem
import wvlet.uni.io.FileHandle
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenOptions
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging as jl
import scala.util.Failure
import scala.util.Random
import scala.util.Success
import scala.util.Try

/** Commits that arrive while the log syncs earlier ones */
class CommitPipelineTest extends UniTest:
  import HeldLog.eventually

  private def commitLater(s: OltpStore, key: String, rv: Long = 0): CompletableFuture[Try[Long]] =
    val result = CompletableFuture[Try[Long]]()
    val k      = Bytes(key)
    val req    = CommitRequest(
      Isolation.SSI,
      rv,
      IndexedSeq(k),
      IndexedSeq.empty,
      IndexedSeq(Write(k, Some(k)))
    )
    val run: Runnable = () => result.complete(Try(s.commit(req)))
    val t             = Thread(run)
    t.setDaemon(true)
    t.start()
    result

  private def store(log: CommitLog, check: Option[CommitCheck] = None): OltpStore = OltpStore(
    OltpConfig(),
    log,
    LsmStore.inMemory(),
    check
  )

  /** Commits `a`, which the log holds, then `b`, which waits for the next append */
  private def twoInFlight(s: OltpStore, log: HeldLog) =
    val a = commitLater(s, "a")
    eventually("a is not appended")(log.written == 1)
    val b = commitLater(s, "b")
    eventually("b is not checked during the append")(s.checkedVersion == 2)
    (a, b)

  test("should neither show nor acknowledge a commit before it is durable") {
    val log    = HeldLog()
    val s      = store(log)
    val (a, b) = twoInFlight(s, log)
    (a.isDone, b.isDone, s.currentVersion) shouldBe (false, false, 0L)
    log.finishAppend()
    a.get() shouldBe Success(1L)
    eventually("b is not appended")(log.written == 2)
    (b.isDone, s.currentVersion) shouldBe (false, 1L)
    s.get(Bytes("b"), 1) shouldBe None
    log.finishAppend()
    b.get() shouldBe Success(2L)
    s.get(Bytes("b"), 2) shouldBe Some(Bytes("b"))
    s.close()
  }

  test("should append the commits that wait for an append together") {
    val log = HeldLog()
    val s   = store(log)
    val a   = commitLater(s, "a")
    eventually("a is not appended")(log.written == 1)
    val waiting = Seq("b", "c", "d").map(commitLater(s, _))
    eventually("the commits are not checked during the append")(s.checkedVersion == 4)
    // The conflict is found only after the last commit was handed to the log
    val conflict = commitLater(s, "b")
    eventually("the conflict is not found")(s.stats.aborts == 1)
    log.finishAppend()
    a.get(20, TimeUnit.SECONDS) shouldBe Success(1L)
    eventually("the commits are not appended together")(log.written == 4)
    log.finishAppend()
    waiting.map(_.get(20, TimeUnit.SECONDS)).toSet shouldBe Set(2L, 3L, 4L).map(Success(_))
    conflict.get(20, TimeUnit.SECONDS).isFailure shouldBe true
    s.close()
  }

  test("should fail every unacknowledged commit when an append fails, and write no more") {
    val log    = HeldLog()
    val s      = store(log)
    val (a, b) = twoInFlight(s, log)
    log.failing = true
    log.finishAppend()
    a.get().isFailure shouldBe true
    b.get().isFailure shouldBe true
    s.currentVersion shouldBe 0L
    s.hasFailed shouldBe true
    s.close()
    s.hasStopped shouldBe true
    log.lastVersion shouldBe 1L
  }

  test("should answer a commit that arrives together with a failed append") {
    answerWithFailedAppend()
  }

  test("should answer every commit when the failure can't be logged") {
    val logger  = Logger(classOf[OltpStore].getName)
    val handler =
      new jl.Handler:
        override def publish(r: jl.LogRecord): Unit =
          if r.getMessage.startsWith("Commit failed") then
            throw IllegalStateException("injected logging failure")
        override def flush(): Unit = ()
        override def close(): Unit = ()
    logger.addHandler(handler)
    try answerWithFailedAppend()
    finally logger.clearHandlers
  }

  private def answerWithFailedAppend(): Unit =
    val log                = HeldLog()
    val checking           = CountDownLatch(1)
    val resume             = CountDownLatch(1)
    val check: CommitCheck =
      (req, _) =>
        if req.writes.exists(_.key == Bytes("slow")) then
          checking.countDown()
          resume.await()
        None
    val s = store(log, Some(check))
    val a = commitLater(s, "a")
    eventually("a is not appended")(log.written == 1)
    val slow = commitLater(s, "slow")
    checking.await()
    val late = commitLater(s, "late")
    eventually("the last commit is not queued")(s.queuedCommits == 1)
    log.failing = true
    log.finishAppend()
    eventually("the failure is not queued")(s.queuedCommits == 2)
    resume.countDown()
    Seq(a, slow, late).foreach(_.get(20, TimeUnit.SECONDS).isFailure shouldBe true)
    s.close()
    log.lastVersion shouldBe 1L

  test("should fail commits while flushes keep failing, and take them again afterwards") {
    val fs = SimFileSystem(Random(0), crashRate = 0.0, keepUnsynced = 0.0)
    val s  = OltpStore(
      OltpConfig().withMemtableBytes(1),
      MemoryCommitLog(),
      LsmStore.open(IOPath.parse("/store/runs"), fs = fs)
    )
    s.flushPatienceMillis = 100
    fs.failWrites = true
    // More frozen memtables than may wait for a flush
    (1 to 3).foreach(i => commitLater(s, s"k${i}").get(20, TimeUnit.SECONDS) shouldBe Success(i))
    Seq("a", "b")
      .map(commitLater(s, _))
      .foreach { c =>
        c.get(20, TimeUnit.SECONDS) match
          case Failure(e: WvletLangException) =>
            e.getMessage shouldContain "injected write failure"
          case other =>
            fail(s"Unexpected answer: ${other}")
      }
    (s.hasFailed, s.currentVersion) shouldBe (false, 3L)
    fs.failWrites = false
    var again = commitLater(s, "c").get(20, TimeUnit.SECONDS)
    // The flush that succeeds may come after this commit is refused
    eventually("the store takes no commits again") {
      if again.isFailure then
        again = commitLater(s, "c").get(20, TimeUnit.SECONDS)
      again.isSuccess
    }
    again shouldBe Success(4L)
    s.get(Bytes("a"), 4) shouldBe None
    s.close()
  }

  test("should acknowledge the group before the one that fails") {
    val log    = HeldLog()
    val s      = store(log)
    val (a, b) = twoInFlight(s, log)
    log.finishAppend()
    eventually("b is not appended")(log.written == 2)
    log.failing = true
    log.finishAppend()
    a.get() shouldBe Success(1L)
    b.get().isFailure shouldBe true
    s.currentVersion shouldBe 1L
    s.close()
  }

  test("should answer a conflict with an append that failed as a conflict") {
    val log = HeldLog()
    val s   = store(log)
    val a   = commitLater(s, "a")
    eventually("a is not appended")(log.written == 1)
    val again = commitLater(s, "a")
    eventually("the conflict is not found")(s.stats.aborts == 1)
    again.isDone shouldBe false
    log.failing = true
    log.finishAppend()
    a.get().isFailure shouldBe true
    again.get() match
      case Failure(e: WvletLangException) =>
        e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      case other =>
        fail(s"Unexpected answer: ${other}")
    s.close()
  }

  test("should end the append in flight and those that wait before a close returns") {
    val log    = HeldLog()
    val s      = store(log)
    val (a, b) = twoInFlight(s, log)
    val closer = Thread(() => s.close())
    closer.start()
    def closeWaits(): Unit =
      closer.join(200)
      closer.isAlive shouldBe true
    closeWaits()
    log.finishAppend()
    eventually("b is not appended")(log.written == 2)
    closeWaits()
    log.finishAppend()
    closer.join(20000)
    closer.isAlive shouldBe false
    (a.get(), b.get()) shouldBe (Success(1L), Success(2L))
    log.lastVersion shouldBe 2L
  }

  test("should cut two failed groups in segments of their own") {
    val dir                                = OltpTestDirs.newDir("two-groups")
    def segments(cut: Option[Long] = None) = SegmentCommitLog(
      dir.resolve("log"),
      segmentBytes = 1,
      cutAfter = cut
    )
    val log                = HeldLog(segments())
    val check: CommitCheck =
      (req, version) =>
        if req.writes.exists(_.key == Bytes("bad")) then
          // Both groups reach the disk while the sequencer is here
          log.finishAppend()
          log.finishAppend()
          eventually("the groups are not in the log")(log.lastVersion == 3)
          throw IllegalStateException("injected failure")
        None
    val s     = store(log, Some(check))
    val first = commitLater(s, "first")
    eventually("the first commit is not appended")(log.written == 1)
    val a = commitLater(s, "a")
    eventually("a is not checked")(s.checkedVersion == 2)
    log.finishAppend()
    first.get() shouldBe Success(1L)
    eventually("a is not appended")(log.written == 2)
    val b = commitLater(s, "b", 1)
    eventually("b is not checked")(s.checkedVersion == 3)
    val bad = commitLater(s, "bad", 1)
    Seq(a, b, bad).foreach(_.get().isFailure shouldBe true)
    s.close()
    s.currentVersion shouldBe 1L
    val reopened = store(segments(Some(1L)))
    reopened.currentVersion shouldBe 1L
    val t = reopened.begin()
    t.put(Bytes("c"), Bytes("c"))
    t.commit() shouldBe 2L
    reopened.close()
    val again = segments()
    again.readFrom(1).map(HistoryMarks.hide(_).writes.map(_.key.utf8)).toList shouldBe
      List(IndexedSeq("first"), IndexedSeq("c"))
    again.close()
  }

  test("should not fail commits that wait for a slow flush after an old failure") {
    val opens = AtomicInteger(0)
    val held  = CountDownLatch(1)
    val fs    =
      new SimFileSystem(Random(0), crashRate = 0.0, keepUnsynced = 0.0):
        override def openFile(path: IOPath, options: OpenOptions): FileHandle =
          // The first flush fails, and the second one is slow
          if opens.incrementAndGet() == 1 then
            throw java.io.IOException("injected open failure")
          held.await()
          super.openFile(path, options)
    val s = OltpStore(
      OltpConfig().withMemtableBytes(1),
      MemoryCommitLog(),
      LsmStore.open(IOPath.parse("/store/runs"), fs = fs)
    )
    s.flushPatienceMillis = 100
    def commit(i: Int) = commitLater(s, s"k${i}")
    commit(1).get(20, TimeUnit.SECONDS) shouldBe Success(1L)
    eventually("no flush failed")(opens.get == 1)
    Thread.sleep(200)
    (2 to 3).foreach(i => commit(i).get(20, TimeUnit.SECONDS) shouldBe Success(i))
    val waiting = commit(4)
    // Longer than the store takes to look at a flush again
    Thread.sleep(1500)
    waiting.isDone shouldBe false
    held.countDown()
    waiting.get(20, TimeUnit.SECONDS) shouldBe Success(4L)
    s.close()
  }

  /** Commits one at a time until the sequencer appends by itself; returns the last version */
  private def commitAlone(s: OltpStore, log: HeldLog): Long =
    var v = 0L
    eventually("the sequencer never appends by itself") {
      log.finishAppend()
      v = commitLater(s, s"alone${v}", v).get().get
      log.appender == "oltp-sequencer"
    }
    v

  test("should append without the log thread only while commits come one at a time") {
    val log = HeldLog()
    val s   = store(log)
    val v   = commitAlone(s, log)
    val a   = commitLater(s, "a", v)
    eventually("a is not appended")(log.written == v + 1)
    log.appender shouldBe "oltp-sequencer"
    val b = commitLater(s, "b", v)
    eventually("b is not queued")(s.queuedCommits == 1)
    (a.isDone, s.currentVersion) shouldBe (false, v)
    log.finishAppend()
    a.get() shouldBe Success(v + 1)
    eventually("b is not appended")(log.written == v + 2)
    log.appender shouldBe "oltp-log"
    val c = commitLater(s, "c", v)
    eventually("c is not checked during the append")(s.checkedVersion == v + 3)
    log.finishAppend()
    log.finishAppend()
    (b.get(), c.get()) shouldBe (Success(v + 2), Success(v + 3))
    s.close()
  }

  test("should stop when an append without the log thread fails") {
    val log = HeldLog()
    val s   = store(log)
    val v   = commitAlone(s, log)
    val a   = commitLater(s, "a", v)
    eventually("a is not appended")(log.written == v + 1)
    log.appender shouldBe "oltp-sequencer"
    val b = commitLater(s, "b", v)
    eventually("b is not queued")(s.queuedCommits == 1)
    log.failing = true
    log.finishAppend()
    Seq(a, b).foreach(_.get(20, TimeUnit.SECONDS).isFailure shouldBe true)
    (s.currentVersion, s.hasFailed) shouldBe (v, true)
    s.close()
    log.written shouldBe v + 1
  }

end CommitPipelineTest
