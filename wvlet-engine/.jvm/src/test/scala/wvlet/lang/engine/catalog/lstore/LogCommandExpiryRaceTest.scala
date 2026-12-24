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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

/**
  * Commands that name an old version, run by one process while another runs an expiry pass:
  * whatever storage call each one is suspended at, every version still retained keeps its files
  */
class LogCommandExpiryRaceTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("v", PType.Int64)))

  private def row(v: Long): Seq[Batch] = Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(v))), 1))

  /** The storage of one process, which stops once before its `at`th call until it is resumed */
  private class ProcessStorage(shared: LogStorage, at: Int) extends LogStorage:
    private val calls   = AtomicInteger()
    private val resumed = CountDownLatch(1)
    val stopped         = CountDownLatch(1)
    @volatile
    var counting: Boolean = false

    def resume(): Unit = resumed.countDown()

    private def step(): Unit =
      if counting && calls.incrementAndGet() == at then
        stopped.countDown()
        resumed.await()

    override def read(path: String): Option[Array[Byte]] =
      step()
      shared.read(path)

    override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
      step()
      shared.putIfAbsent(path, bytes)

    override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
      step()
      shared.list(prefix, after, limit)

    override def put(path: String, bytes: Array[Byte]): Unit =
      step()
      shared.put(path, bytes)

    override def delete(path: String): Unit =
      step()
      shared.delete(path)

    override def info(path: String): Option[LogFileInfo] = shared.info(path)

  end ProcessStorage

  /** A process that opens the database, then runs `body` until its storage stops it */
  private class Process(shared: LogStorage, at: Int)(body: LogWarehouse => Unit):
    private val storage   = ProcessStorage(shared, at)
    private val warehouse = open(storage)
    @volatile
    private var failure: Option[Throwable] = None

    @volatile
    private var done = false

    private val thread = Thread(() =>
      try
        body(warehouse)
      catch
        case e: Throwable =>
          failure = Some(e)
      finally
        done = true
        storage.stopped.countDown()
    )

    thread.setDaemon(true)

    /** Runs until the stop or the end; true when it stopped */
    def runToStop(): Boolean =
      storage.counting = true
      thread.start()
      storage.stopped.await()
      !done

    def finish(): Option[Throwable] =
      storage.resume()
      thread.join()
      failure

  end Process

  // Every file goes to a partition set when `inline` is 0
  private var inline = LogWarehouse.DefaultMaxInlineFileBytes

  private def open(s: LogStorage): LogWarehouse =
    new LogWarehouse("target/lstore-race", LogCatalog.open(s), maxInlineFileBytes = inline)

  private def copyOf(s: LogStorage): MemoryLogStorage =
    val c = MemoryLogStorage()
    s.list("", limit = Int.MaxValue).foreach(p => c.put(p, s.read(p).get))
    c

  // `t` replaced twice, and `d` replaced, dropped, and dropped again under the same name
  private def history(): LogStorage =
    val s = MemoryLogStorage()
    LogCatalog.create(s)
    val w = open(s)
    w.replace("t", schema, row(1))
    w.replace("d", schema, row(10))
    w.replace("t", schema, row(2))
    w.replace("t", schema, row(3))
    w.drop("d")
    w.replace("u", schema, row(4))
    s

  private val now = System.currentTimeMillis() + 60 * 1000L

  // A pass that keeps only the latest version, and no dropped table
  private def expire(w: LogWarehouse): Unit = w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), now)

  // Runs `command` and a pass, each suspended once: the first up to its call `i`, then the second up
  // to its call `j`, then the first to its end, then the second. Tries all i and j
  private def race(name: String)(command: LogWarehouse => Unit): Unit = Seq(
    LogWarehouse.DefaultMaxInlineFileBytes,
    0
  ).foreach { bytes =>
    inline = bytes
    val base      = history()
    val committed = AtomicInteger()
    val refused   = AtomicInteger()
    val lost      = ConcurrentLinkedQueue[String]()

    // Returns whether the first and the second were suspended
    def run(commandFirst: Boolean, i: Int, j: Int): (Boolean, Boolean) =
      val s = copyOf(base)
      val c =
        Process(
          s,
          if commandFirst then
            i
          else
            j
        )(command)
      val p =
        Process(
          s,
          if commandFirst then
            j
          else
            i
        )(expire)
      val (first, second) =
        if commandFirst then
          (c, p)
        else
          (p, c)
      val stopped = (first.runToStop(), second.runToStop())
      first.finish()
      second.finish()
      p.finish().foreach(e => throw e)
      c.finish() match
        case None =>
          committed.incrementAndGet()
        case Some(e: WvletLangException)
            if e.statusCode == StatusCode.VERSION_EXPIRED ||
              e.statusCode == StatusCode.COMMIT_CONFLICT =>
          refused.incrementAndGet()
        case Some(e) =>
          throw e
      FullExpiry
        .missing(s)
        .headOption
        .foreach(m => lost.add(s"command first: ${commandFirst}, ${i}, ${j}: ${m}"))
      stopped

    end run

    val workers = 4
    TaskRunner.inParallel(TaskRunner.default, workers) { w =>
      Seq(true, false).foreach { commandFirst =>
        Iterator
          .from(w + 1, workers)
          .takeWhile { i =>
            val stops = Iterator.from(1).map(run(commandFirst, i, _))
            // Until the second runs to its end, or at once when the first does
            stops.dropWhile(_ == (true, true)).next()._1
          }
          .foreach(_ => ())
      }
    }
    info(s"${name}: ${committed} committed, ${refused} refused, ${lost.size} lost files")
    Option(lost.peek()) shouldBe None
    (committed.get > 0 && refused.get > 0) shouldBe true
  }

  test("restore a live table's version") {
    race("restore")(w => w.restoreTable("t", Some(1), None))
  }

  test("restore a table's version under a new name") {
    race("restore as")(w => w.restoreTable("t", Some(3), Some("t3")))
  }

  test("restore a dropped table") {
    race("restore dropped")(w => w.restoreTable("d", None, None))
  }

  test("clone a version of a table") {
    race("clone")(w => w.cloneTable("c", "t", Some(1)))
  }

  test("clone in a transaction block") {
    race("clone in a block") { w =>
      w.beginTransaction()
      w.cloneTable("c", "t", Some(1))
      w.endTransaction(publish = true)
    }
  }

  test("create a branch from a version") {
    race("branch")(w => w.catalog.createBranch("b", Some(3)))
  }

  test("name an older version that a session pinned") {
    race("snapshot") { w =>
      open(w.catalog.database).replace("t", schema, row(5))
      w.createSnapshot("s")
    }
  }

  test("run passes after one that found a branch before its floors were recorded") {
    inline = 0
    try
      val s = copyOf(history())
      val w = open(s)
      expire(w)
      val head = w.catalog.head
      // What the creator has done when it is suspended before it records the floors
      LogBranches.create(s, "b", LogBranches.Main, head)
      // The policy alone keeps versions that the pass before deleted
      w.catalog.expire(Some(RetentionPolicy(0, 100, 0)), now)
      open(s).catalog.onBranch("b").floor.floor shouldBe head
      w.catalog.expire(Some(RetentionPolicy(0, 100, 0)), now)
      FullExpiry.missing(s) shouldBe Nil
    finally
      inline = LogWarehouse.DefaultMaxInlineFileBytes
  }

  test("keep a branch's versions by the policy when it was made before the first pass") {
    val s = copyOf(history())
    val w = open(s)
    w.catalog.createBranch("b", Some(5))
    // As a pass that listed the branches before `b` was created
    RetentionRecord.update(s)(_.copy(branches = Map(LogBranches.Main -> BranchFloor(6))))
    w.catalog.expire(Some(RetentionPolicy(0, 2, 0)), now)
    open(s).catalog.onBranch("b").floor.floor shouldBe 4L
  }

end LogCommandExpiryRaceTest
