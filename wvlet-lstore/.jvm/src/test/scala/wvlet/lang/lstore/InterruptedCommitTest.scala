package wvlet.lang.lstore

import wvlet.lang.lstore.CommitResult.*
import wvlet.lang.lstore.KeyValueLog.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** A caller that writes the batch of others is interrupted, such as by a cancelled query */
class InterruptedCommitTest extends UniTest:

  test("should commit what others submitted when the caller that writes is interrupted") {
    val local   = LocalLogStorage(Files.createTempDirectory("wvlet-interrupt").toString)
    val entered = CountDownLatch(1)
    val go      = CountDownLatch(1)
    val storage =
      new LogStorage:
        export local.{putIfAbsent as _, *}
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
          if LogStorage.isLogPath(path) && entered.getCount > 0 then
            entered.countDown()
            // Waits without looking at the interrupt, as a write to a disk does
            while go.getCount > 0 do
              Thread.onSpinWait()
          local.putIfAbsent(path, bytes)
    val n                             = Node(storage, backoff = CommitBackoff.none)
    val interrupted                   = CompletableFuture[Boolean]()
    def submit(id: String, key: Long) =
      val result        = CompletableFuture[CommitResult]()
      val run: Runnable =
        () =>
          try
            result.complete(n.committer.submit(tx(id, Seq(put(id, key)))))
            if id == "a" then
              interrupted.complete(Thread.currentThread().isInterrupted)
          catch
            case e: Throwable =>
              result.completeExceptionally(e)
      val thread = Thread(run)
      thread.start()
      (thread, result)
    val (leader, a) = submit("a", 1)
    entered.await(30, TimeUnit.SECONDS) shouldBe true
    val (waiting, b) = submit("b", 2)
    val deadline     = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
    while waiting.getState != Thread.State.WAITING && waiting.isAlive &&
      System.nanoTime() < deadline
    do
      Thread.sleep(1)
    waiting.getState shouldBe Thread.State.WAITING
    leader.interrupt()
    go.countDown()
    a.get(30, TimeUnit.SECONDS) shouldBe Committed(1)
    b.get(30, TimeUnit.SECONDS) shouldBe Committed(2)
    // The caller still learns that it was interrupted
    interrupted.get(30, TimeUnit.SECONDS) shouldBe true
  }

  test("should check a transaction again when the check was interrupted") {
    val n     = Node(MemoryLogStorage())
    var first = true
    val c     = Committer(
      n.storage,
      n.follower,
      (base, earlier, t) =>
        if first then
          first = false
          throw InterruptedException()
        n.rules.validate(base, earlier, t)
      ,
      backoff = CommitBackoff.none
    )
    c.submit(tx("a", Seq(put("x", 1)))) shouldBe Committed(1)
    Thread.interrupted() shouldBe true
  }

end InterruptedCommitTest
