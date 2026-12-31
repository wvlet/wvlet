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

  private def withInline(bytes: Int)(body: => Unit): Unit =
    inline = bytes
    try body
    finally inline = LogWarehouse.DefaultMaxInlineFileBytes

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

  // After every commit these tests make, also on a slow machine
  private val now = System.currentTimeMillis() + 3600 * 1000L

  // A pass that keeps only the latest version, and no dropped table
  private def expire(w: LogWarehouse): Unit = w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), now)

  // Runs `command` and a pass, each suspended once: the first up to its call `i`, then the second up
  // to its call `j`, then the first to its end, then the second. Tries all i and j
  private def race(name: String)(command: LogWarehouse => Unit): Unit = Seq(
    LogWarehouse.DefaultMaxInlineFileBytes,
    0
  ).foreach { bytes =>
    withInline(bytes)(raceOf(name)(command))
  }

  private def raceOf(name: String)(command: LogWarehouse => Unit): Unit =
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

  end raceOf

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

  // Past the grace period, so a pass also truncates the log
  private val later = now + 4L * 24 * 3600 * 1000

  // `history`, with a snapshot of version 3, which stays readable below the floor, and later commits
  private def withSnapshot(): LogStorage =
    val s = history()
    val w = open(s)
    w.catalog.commit(Seq(CatalogOp.CreateSnapshot("s", None, 3)))
    w.replace("t", schema, row(5))
    w.replace("u", schema, row(6))
    w.replace("u", schema, row(7))
    s

  // Creates branch `b` at version `fork` while a pass that keeps the last three versions truncates
  // the log, each suspended once as in `race`. `finished` checks the storage when both ended, and
  // `crashed` when the creator never went on from its call `i`
  private def raceTruncation(
      fork: Long
  )(finished: (LogStorage, Boolean) => Unit, crashed: LogStorage => Unit): Unit =
    val base                        = withSnapshot()
    val truncated                   = AtomicInteger()
    def pass(w: LogWarehouse): Unit =
      if w.catalog.expire(Some(RetentionPolicy(0, 3, 0)), later).logBatches > 0 then
        truncated.incrementAndGet()
    def create(w: LogWarehouse): Unit = w.catalog.createBranch("b", Some(fork))
    def run(createFirst: Boolean, i: Int, j: Int): (Boolean, Boolean) =
      val s = copyOf(base)
      val c =
        Process(
          s,
          if createFirst then
            i
          else
            j
        )(create)
      val p =
        Process(
          s,
          if createFirst then
            j
          else
            i
        )(pass)
      val (first, second) =
        if createFirst then
          (c, p)
        else
          (p, c)
      val stopped = (first.runToStop(), second.runToStop())
      first.finish()
      second.finish()
      p.finish().foreach(e => throw e)
      val created =
        c.finish() match
          case None =>
            true
          case Some(e: WvletLangException) if e.statusCode == StatusCode.VERSION_EXPIRED =>
            false
          case Some(e) =>
            throw e
      finished(s, created)
      stopped
    end run
    TaskRunner.inParallel(TaskRunner.default, 4) { w =>
      Seq(true, false).foreach { createFirst =>
        Iterator
          .from(w + 1, 4)
          .takeWhile { i =>
            Iterator.from(1).map(run(createFirst, i, _)).dropWhile(_ == (true, true)).next()._1
          }
          .foreach(_ => ())
      }
    }
    Iterator
      .from(1)
      .takeWhile { i =>
        val s       = copyOf(base)
        val c       = Process(s, i)(create)
        val stopped = c.runToStop()
        if stopped then
          pass(open(s))
          crashed(s)
          c.finish()
        stopped
      }
      .foreach(_ => ())
    truncated.get > 0 shouldBe true

  end raceTruncation

  for
    (bytes, files, forks) <- Seq(
      (LogWarehouse.DefaultMaxInlineFileBytes, "inline files", Seq(3L, 7L, 8L, 9L, 10L)),
      (0, "files in partition sets", Seq(3L, 8L))
    )
    fork <- forks
  do
    test(s"open a branch with ${files} created at version ${fork} while the log is truncated") {
      withInline(bytes) {
        raceTruncation(fork)(
          (s, created) =>
            if created then
              open(s).catalog.onBranch("b").head shouldBe fork
              open(s).catalog.expire(Some(RetentionPolicy(0, 1, 0)), later)
              open(s).catalog.onBranch("b").head shouldBe fork
            FullExpiry.missing(s) shouldBe Nil
          ,
          s => open(s).catalog.expire(Some(RetentionPolicy(0, 1, 0)), later)
        )
      }
    }

  // A branch left by a creator that crashed after a pass at `at` expired its fork
  private def leftover(at: Long): MemoryLogStorage =
    val s = copyOf(history())
    val w = open(s)
    w.replace("t", schema, row(5))
    w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), at)
    LogBranches.create(s, "b", LogBranches.Main, 3)
    s

  for (name, at) <- Seq("whose partition sets expired" -> now, "whose log was truncated" -> later)
  do
    test(s"expire other tables beside a leftover branch ${name}") {
      inline = 0
      try
        val s = leftover(at)
        for n <- 1 to 3 do
          val w = open(s)
          w.replace("t", schema, row(10 + n))
          w.replace("u", schema, row(20 + n))
          val e = w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), at + n)
          e.files >= 2 shouldBe true
          e.unusableBranches shouldBe Seq("b")
          BranchUsage.of(w.catalog, at + n).contains(LogBranches.Main) shouldBe true
          w.catalog.branches.map(b => (b.name, w.catalog.headOf(b))) shouldBe
            Seq("b" -> Option.when(at == now)(3L))
        // Of the files, only the branch's partition sets are reported
        LogCatalogCheck.run(s).issues.filter(_.path.startsWith("data/")) shouldBe Nil
        open(s).catalog.dropBranch("b")
        val w = open(s)
        w.replace("t", schema, row(30))
        w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), at + 10).unusableBranches shouldBe Nil
        FullExpiry.missing(s) shouldBe Nil
      finally
        inline = LogWarehouse.DefaultMaxInlineFileBytes
    }

  test("go on beside a branch made from a leftover one") {
    inline = 0
    try
      val s = leftover(now)
      val w = open(s)
      w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), now)
      w.catalog.onBranch("b").createBranch("c")
      w.replace("t", schema, row(11))
      val e = w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), now + 1)
      (e.files > 0) shouldBe true
      e.unusableBranches shouldBe Seq("b")
    finally
      inline = LogWarehouse.DefaultMaxInlineFileBytes
  }

  test("fail and delete no file when a finished branch misses a partition set") {
    inline = 0
    try
      val s = copyOf(history())
      val w = open(s)
      w.catalog.createBranch("b", Some(4))
      w.replace("t", schema, row(5))
      w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), now).unusableBranches shouldBe Nil
      val b    = open(s).catalog.onBranch("b")
      val sets = b.relations.partitionSets.entries.map((k, v) => k._2 -> v.last.row.set.path).toMap
      val t    = b.latest.tableId("t").get
      b.latest.liveSets(t).flatMap(sets.get).foreach(s.delete)
      w.replace("t", schema, row(6))
      val files = s.list("data/", limit = Int.MaxValue)
      val e     = intercept[WvletLangException](
        open(s).catalog.expire(Some(RetentionPolicy(0, 1, 0)), now + 1)
      )
      e.getMessage shouldContain "Branch b can't be read"
      s.list("data/", limit = Int.MaxValue) shouldBe files
    finally
      inline = LogWarehouse.DefaultMaxInlineFileBytes
  }

  // `history` with a branch `p` that has its own commit
  private def withParent(): LogStorage =
    val s = copyOf(history())
    open(s).catalog.createBranch("p")
    new LogWarehouse(
      "target/lstore-race",
      LogCatalog.open(s, branch = "p"),
      maxInlineFileBytes = inline
    ).replace("t", schema, row(8))
    s

  private def expireLatest(s: LogStorage, at: Long): Expiry = open(s)
    .catalog
    .expire(Some(RetentionPolicy(0, 1, 0)), at)

  test("expire beside a branch whose parent was dropped while it was created") {
    val base = withParent()
    // Whether the creator crashed (it never goes on), or finished after the drop
    val left     = AtomicInteger()
    val refused  = AtomicInteger()
    var suspends = true
    var i        = 1
    while suspends do
      val s       = copyOf(base)
      val creator = Process(s, i)(_.catalog.onBranch("p").createBranch("b"))
      suspends = creator.runToStop()
      if suspends then
        val hasChild = LogBranches.read(s, "b").isDefined
        // As a `drop branch p` that listed the branches before `b` was there
        s.delete("branches/p/branch.json")
        val w = open(s)
        w.replace("t", schema, row(9))
        val finished =
          hasChild && w.catalog.retention.branches.contains(LogBranches.read(s, "b").get.id)
        if hasChild && !finished then
          left.incrementAndGet()
          val e = expireLatest(s, now)
          e.unusableBranches shouldBe Seq("b")
          (e.files > 0) shouldBe true
          BranchUsage.of(w.catalog, now).keySet shouldBe Set(LogBranches.Main)
          w.catalog.headOf(LogBranches.read(s, "b").get) shouldBe None
          LogCatalogCheck.run(s).issues.map(_.path) shouldContain "branch b"
        creator.finish() match
          case Some(e: WvletLangException) =>
            refused.incrementAndGet()
            e.getMessage shouldContain "p"
          case other =>
            fail(s"stopped at call ${i}: ${other}")
        LogBranches.read(s, "b") shouldBe None
        expireLatest(s, now + 1).unusableBranches shouldBe Nil
        FullExpiry.missing(s) shouldBe Nil
      i += 1
    end while
    (left.get > 0 && refused.get > left.get) shouldBe true
  }

  test("expire beside a leftover branch whose parent's name was taken again") {
    val s = withParent()
    LogBranches.create(s, "b", "p", LogCatalog.open(s, branch = "p").head)
    s.delete("branches/p/branch.json")
    open(s).catalog.createBranch("p")
    expireLatest(s, now).unusableBranches shouldBe Seq("b")
    expireLatest(s, later).unusableBranches shouldBe Seq("b")
    open(s).catalog.dropBranch("b")
    expireLatest(s, later + 1).unusableBranches shouldBe Nil
    FullExpiry.missing(s) shouldBe Nil
  }

  test("refuse a branch whose grandparent was dropped while it was created") {
    val base = withParent()
    open(base).catalog.onBranch("p").createBranch("b")
    var refused  = 0
    var suspends = true
    var i        = 1
    while suspends do
      val s       = copyOf(base)
      val creator = Process(s, i)(_.catalog.onBranch("b").createBranch("d"))
      suspends = creator.runToStop()
      if suspends then
        s.delete("branches/p/branch.json")
        creator.finish().isDefined shouldBe true
        LogBranches.read(s, "d") shouldBe None
        refused += 1
      i += 1
    refused > 5 shouldBe true
  }

  test("remove a new branch whose parent was dropped, though it has a child") {
    val base     = withParent()
    var refused  = 0
    var suspends = true
    var i        = 1
    while suspends do
      val s       = copyOf(base)
      val creator = Process(s, i)(_.catalog.onBranch("p").createBranch("b"))
      suspends = creator.runToStop()
      if suspends && LogBranches.read(s, "b").isDefined then
        LogBranches.create(s, "c", "b", open(s).catalog.onBranch("b").head)
        s.delete("branches/p/branch.json")
        creator.finish().map(_.getMessage).getOrElse("") shouldContain "dropped meanwhile"
        s.list("branches/").filter(_.endsWith("branch.json")) shouldBe Seq("branches/c/branch.json")
        expireLatest(s, now).unusableBranches shouldBe Seq("c")
        refused += 1
      else
        creator.finish()
      i += 1
    refused > 2 shouldBe true
  }

  test("fail and delete no file when the parent of a branch in use is gone") {
    val s = withParent()
    open(s).catalog.onBranch("p").createBranch("b")
    open(s).replace("t", schema, row(9))
    s.delete("branches/p/branch.json")
    val files = s.list("data/", limit = Int.MaxValue)
    val e     = intercept[WvletLangException](expireLatest(s, now))
    e.getMessage shouldContain "of branch b was dropped"
    s.list("data/", limit = Int.MaxValue) shouldBe files
  }

  test("fail when the log of a branch with recorded floors is gone") {
    val s = leftover(later)
    val b = LogBranches.read(s, "b").get
    RetentionRecord.update(s)(_.copy(branches = Map(b.id -> BranchFloor(3))))
    val e = intercept[WvletLangException](
      open(s).catalog.expire(Some(RetentionPolicy(0, 1, 0)), later + 1)
    )
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should delete a dropped table's files after a branch that read them goes during a pass") {
    // Files that commits name themselves, which only root partition sets list later
    inline = LogWarehouse.DefaultMaxInlineFileBytes
    val policy = Some(RetentionPolicy(0, 1, 0))
    val base   = MemoryLogStorage()
    LogCatalog.create(base)
    val w = open(base)
    w.replace("t", schema, row(1))
    w.replace("live", schema, row(1))
    w.catalog.expire(policy, now)
    w.catalog.createBranch("b")
    w.drop("t")
    w.append("live", schema, row(2))
    val file    = base.list("data/", limit = Int.MaxValue)
    var stopped = true
    var forgot  = 0
    var at      = 1
    while stopped do
      val s    = copyOf(base)
      val pass = Process(s, at)(_.catalog.expire(policy, later))
      stopped = pass.runToStop()
      open(s).catalog.dropBranch("b")
      // A pass that finds the branch gone may fail; the next one starts over
      pass.finish()
      // Each process opens from the latest root
      for i <- 2 to 3 do
        open(s).catalog.expire(policy, later + i)
      val left = s.list("data/", limit = Int.MaxValue)
      (at, left.size) shouldBe (at, file.size - 1)
      LogCatalogCheck.run(s).issues shouldBe Nil
      if open(s).catalog.latest.horizon > 0 then
        forgot += 1
      at += 1
    forgot > 10 shouldBe true
  }

end LogCommandExpiryRaceTest
