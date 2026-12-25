package wvlet.lang.runner

import wvlet.lang.runner.FlowRunStore.SlotClaim
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.lstore.FaultPlan
import wvlet.lang.lstore.FaultyLogStorage
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTruncationMarks
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage

import java.io.IOException
import java.nio.file.Files

/** The run store contract on a log in an object store, plus its commits, roots, and format */
class LogFlowRunStoreTest extends FlowRunStoreSuite:

  override protected def withStorage(body: (() => FlowRunStore) => Unit): Unit =
    val objects = MemoryObjectStore()
    body(() => LogFlowRunStore(ObjectLogStorage(objects, "s3://bucket/flow-runs")))

  private def running(runId: String, flowName: String = "FlowA"): FlowRunRecord = record(
    runId,
    flowName,
    FlowRunRecord.STATE_RUNNING,
    100L
  )

  test("keep every change when storage loses answers, delays writes, and fails reads") {
    (1 to 15).foreach { seed =>
      val storage = MemoryLogStorage()
      // A failed call is repeated, as the executor and the user do
      def retrying[A](body: => A): A =
        var result = Option.empty[A]
        var tries  = 0
        while result.isEmpty do
          tries += 1
          try
            result = Some(body)
          catch
            case e: IOException if tries < 100 =>
        result.get
      val stores = (1 to 2).map { i =>
        val faulty = FaultyLogStorage(storage, FaultPlan.random(seed * 10L + i))
        retrying(LogFlowRunStore(faulty, retryWaitMillis = 0))
      }
      (1 to 20).foreach { i =>
        val id    = s"run${i}"
        val store = stores(i % 2)
        retrying(store.claimRunSlot(running(id), concurrencyLimit = 1)) shouldBe SlotClaim.Claimed
        retrying(stores((i + 1) % 2).claimRunSlot(running(s"late${i}"), 1)) shouldBe
          SlotClaim.NoFreeSlot
        retrying(store.save(record(id, "FlowA", FlowRunRecord.STATE_SUCCESS, 100L)))
      }
      val after = LogFlowRunStore(storage).list()
      after.map(_.runId).toSet shouldBe (1 to 20).map(i => s"run${i}").toSet
      after.map(_.state).distinct shouldBe List(FlowRunRecord.STATE_SUCCESS)
    }
  }

  test("let a run claim again when the answer to its first claim was lost") {
    val storage = MemoryLogStorage()
    LogFlowRunStore(storage).claimRunSlot(running("run1"), concurrencyLimit = 1) shouldBe
      SlotClaim.Claimed
    val again = LogFlowRunStore(storage)
    again.claimRunSlot(running("run1"), concurrencyLimit = 1) shouldBe SlotClaim.Claimed
    again.claimRunSlot(running("run2"), concurrencyLimit = 1) shouldBe SlotClaim.NoFreeSlot
  }

  test("go on after an error that stopped a commit") {
    val storage = MemoryLogStorage()
    var refuse  = false
    val store   = LogFlowRunStore(
      new LogStorage:
        export storage.{putIfAbsent as _, *}
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
          if refuse then
            throw StatusCode.PERMISSION_DENIED.newException("access denied")
          storage.putIfAbsent(path, bytes)
    )
    refuse = true
    val e = intercept[WvletLangException](store.save(running("run1")))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    refuse = false
    store.save(running("run2"))
    store.list().map(_.runId) shouldBe List("run2")
  }

  test("record a change of an interrupted thread, which stays interrupted") {
    val store = LogFlowRunStore(MemoryLogStorage())
    try
      Thread.currentThread().interrupt()
      store.save(running("run1"))
      store.list().map(_.runId) shouldBe List("run1")
      Thread.currentThread().isInterrupted shouldBe true
    finally
      Thread.interrupted()
  }

  test("keep the two latest roots") {
    val objects = MemoryObjectStore()
    // Closing waits for the cleanup, which a root written during another cleanup goes without
    (1 to 4).foreach { _ =>
      val store = LogFlowRunStore(ObjectLogStorage(objects, "s3://bucket/flow-runs"))
      commits(store, LogFlowRunStore.RootInterval)
      store.close()
    }
    objects.keys.count(k => k.contains("/roots/0")) shouldBe 2
  }

  test("clean up again after a root that was written during a cleanup") {
    val storage  = MemoryLogStorage()
    val started  = java.util.concurrent.CountDownLatch(1)
    val goOn     = java.util.concurrent.CountDownLatch(1)
    val interval = LogFlowRunStore.RootInterval
    val store    = LogFlowRunStore(
      new LogStorage:
        export storage.{deleteAll as _, *}
        override def deleteAll(paths: Seq[String]): Unit =
          if paths.exists(_.startsWith("roots/")) then
            started.countDown()
            goOn.await()
          storage.deleteAll(paths)
    )
    try
      // The third root is the first one with an older one to delete
      commits(store, interval * 3)
      started.await(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      commits(store, interval)
    finally
      goOn.countDown()
      store.close()
    storage.list("roots/0", limit = Int.MaxValue).size shouldBe 2
  }

  test("save runs while a root is being written, and write it before closing") {
    val storage = MemoryLogStorage()
    val slow    = java.util.concurrent.CountDownLatch(1)
    val store   = LogFlowRunStore(
      new LogStorage:
        export storage.{putIfAbsent as _, *}
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
          if path.startsWith("roots/") then
            slow.await()
          storage.putIfAbsent(path, bytes)
    )
    val n = LogFlowRunStore.RootInterval + 10
    // Hangs if a save waits for the root
    (1 to n).foreach(i => store.save(running(s"run${i}")) shouldBe true)
    storage.list("roots/0") shouldBe Nil
    slow.countDown()
    store.close()
    storage.list("roots/0") shouldBe List(LogStorage.rootPath(LogFlowRunStore.RootInterval.toLong))
    LogFlowRunStore(storage).list().size shouldBe n
  }

  test("open from a root and the log after it") {
    val objects = MemoryObjectStore()
    def storage = ObjectLogStorage(objects, "s3://bucket/flow-runs")
    val store   = LogFlowRunStore(storage)
    store.save(running("run0").copy(leaseExpiresAtMillis = Some(500L)))
    store.requestCancel("run0")
    store.refreshLease("run0", None, 1000L)
    (1 to LogFlowRunStore.RootInterval).foreach(i => store.save(running(s"run${i % 7 + 1}")))
    awaitRoot(store)
    objects.keys.count(_.contains("/roots/")) shouldBe 2
    val expected = store.list()

    objects.resetRequests()
    val opened = LogFlowRunStore(storage)
    (objects.requests("get") < 20) shouldBe true
    opened.list() shouldBe expected
    opened.get("run0").flatMap(_.leaseExpiresAtMillis) shouldBe Some(1000L)
    opened.cancelRequested("run0") shouldBe true

    // A root is only a shortcut: the whole log gives the same runs
    storage.put(LogStorage.rootPath(LogFlowRunStore.RootInterval.toLong), Array[Byte](1, 2, 3))
    LogFlowRunStore(storage).list() shouldBe expected
  }

  private val interval = LogFlowRunStore.RootInterval
  private val days     = 24L * 3600 * 1000

  /** A process whose clock is `offset` ahead of the storage's file times */
  private class Process(storage: LogStorage, var offset: Long = 0):
    val store = LogFlowRunStore(storage, clock = () => System.currentTimeMillis() + offset)

  // Commits in memory are faster than the root that one of them starts
  private def commits(store: LogFlowRunStore, n: Int): Unit = (1 to n).foreach { i =>
    store.save(running(s"run${i % 7}"))
    awaitRoot(store)
  }

  private def awaitRoot(store: LogFlowRunStore): Unit =
    while store.isWritingRoot do
      Thread.sleep(1)

  private def logSeqs(storage: LogStorage): Seq[Long] = storage
    .list("log/", limit = Int.MaxValue)
    .map(LogStorage.seqOf)

  /** A log of three roots, truncated to the older of the two latest */
  private def truncated(storage: LogStorage): List[FlowRunRecord] =
    val young = Process(storage).store
    young.save(running("first"))
    commits(young, interval * 3 - 1 - logSeqs(storage).size)
    young.close()
    logSeqs(storage).head shouldBe 1L
    val later = Process(storage, 5 * days).store
    commits(later, 1)
    later.close()
    logSeqs(storage).head shouldBe interval * 2L
    LogFlowRunStore(storage).list()

  test("delete only batches that both kept roots cover and that are past the grace period") {
    val storage  = MemoryLogStorage()
    val expected = truncated(storage)
    expected.map(_.runId).toSet shouldBe (0 to 6).map(i => s"run${i}").toSet + "first"
    logSeqs(storage) shouldBe (interval * 2L to interval * 3L)
    LogTruncationMarks.readAfter(storage, LogTruncationMarks.Empty) shouldBe
      LogTruncationMarks.Seen(1, interval * 2L)
    // Within a day, a later root leaves the mark and the log as they are
    val next = Process(storage, 3 * days + days / 2).store
    commits(next, interval)
    next.close()
    logSeqs(storage).head shouldBe interval * 2L
  }

  test("open a truncated log from the older root when the latest can't be read") {
    val storage  = MemoryLogStorage()
    val expected = truncated(storage)
    storage.put(LogStorage.rootPath(interval * 3L), Array[Byte](1, 2, 3))
    LogFlowRunStore(storage).list() shouldBe expected
    storage.delete(LogStorage.rootHintPath)
    LogFlowRunStore(storage).list() shouldBe expected
  }

  test("fail to open a truncated log without a readable root") {
    val storage = MemoryLogStorage()
    truncated(storage)
    List(2, 3).foreach(n => storage.put(LogStorage.rootPath(interval.toLong * n), Array[Byte](1)))
    val e = intercept[WvletLangException](LogFlowRunStore(storage))
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
    e.getMessage shouldContain "no readable root"
  }

  test("delete nothing while one of the two latest roots can't be read") {
    val storage = MemoryLogStorage()
    val young   = Process(storage).store
    commits(young, interval * 3 - 1)
    young.close()
    val late = Process(storage, 5 * days).store
    storage.put(LogStorage.rootPath(interval * 2L), Array[Byte](1))
    commits(late, 1)
    late.close()
    logSeqs(storage).head shouldBe 1L
    storage.read(LogTruncationMarks.path(1)) shouldBe None
  }

  test("open a log whose truncation stopped after its mark or between deletes") {
    val storage = MemoryLogStorage()
    var deletes = 0
    val dying   =
      new LogStorage:
        export storage.{delete as _, deleteAll as _, info as _, *}
        override def info(path: String): Option[LogFileInfo] = storage.info(path)
        override def delete(path: String): Unit              =
          if path.startsWith("log/") then
            deletes += 1
            if deletes > 3 then
              throw IOException("the process died")
          storage.delete(path)
    val young = Process(storage).store
    commits(young, interval * 3 - 1)
    young.close()
    val late = Process(dying, 5 * days).store
    commits(late, 1)
    late.close()
    val expected = LogFlowRunStore(storage).list()
    logSeqs(storage).head shouldBe 4L
    storage.put(LogStorage.rootPath(interval * 3L), Array[Byte](1))
    LogFlowRunStore(storage).list() shouldBe expected
    // The rest goes once the two latest roots can be read again
    (1 to 2).foreach { _ =>
      val next = Process(storage, 5 * days).store
      commits(next, interval)
      next.close()
    }
    (logSeqs(storage).head >= interval * 2L) shouldBe true
  }

  test("go on in a process that slept through a truncation, without losing a change") {
    List[(String, FlowRunStore => Any)](
      "read"  -> (_.list()),
      "save"  -> (_.save(running("late"))),
      "claim" -> (_.claimRunSlot(running("late", "FlowB"), 1))
    ).foreach { (_, wakeUp) =>
      val storage = MemoryLogStorage()
      val sleeper = Process(storage)
      sleeper.store.save(running("first"))
      truncated(storage)
      sleeper.offset = 5 * days
      wakeUp(sleeper.store)
      sleeper.store.list() shouldBe LogFlowRunStore(storage).list()
      sleeper.store.save(running("later")) shouldBe true
      LogFlowRunStore(storage).get("later").isDefined shouldBe true
      logSeqs(storage).head shouldBe interval * 2L
    }
  }

  test("report a change as failed when the process slept between its check and its write") {
    val storage = MemoryLogStorage()
    var onPut   = () => ()
    val paused  =
      new LogStorage:
        export storage.{putIfAbsent as _, *}
        override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
          if path.startsWith("log/") then
            val pause = onPut
            onPut = () => ()
            pause()
          storage.putIfAbsent(path, bytes)
    val sleeper = Process(paused)
    sleeper.store.save(running("first"))
    onPut =
      () =>
        truncated(storage)
        sleeper.offset = 5 * days
    intercept[WvletLangException](sleeper.store.save(running("late")))
    sleeper.store.get("late") shouldBe None
    sleeper.store.save(running("late")) shouldBe true
    LogFlowRunStore(storage).get("late").isDefined shouldBe true
  }

  test("open without listing the log or the roots") {
    val objects = MemoryObjectStore()
    def storage = ObjectLogStorage(objects, "s3://bucket/flow-runs")
    val store   = LogFlowRunStore(storage)
    commits(store, interval * 2)
    store.close()
    objects.resetRequests()
    LogFlowRunStore(storage).list().size shouldBe 7
    objects.requests.getOrElse("list", 0L) shouldBe 0L
  }

  test("send a fixed number of requests per operation") {
    val objects = MemoryObjectStore()
    val store   = LogFlowRunStore(ObjectLogStorage(objects, "s3://bucket/flow-runs"))
    (1 to 50).foreach(i => store.save(record(s"old${i}", "FlowA", FlowRunRecord.STATE_SUCCESS, 1L)))
    def requests(body: => Any): Map[String, Long] =
      objects.resetRequests()
      body
      objects.requests
    val lease = running("run1").copy(leaseExpiresAtMillis = Some(Long.MaxValue))
    requests(store.claimRunSlot(lease, 2)) shouldBe Map("get" -> 2L, "putIfAbsent" -> 1L)
    // The end of the log, and the lease of the run that holds the slot
    requests(store.claimRunSlot(lease.copy(runId = "run2"), 1)) shouldBe Map("get" -> 2L)
    requests(store.save(lease)) shouldBe Map("get" -> 1L, "putIfAbsent" -> 1L)
    requests(store.refreshLease("run1", None, 1L)) shouldBe Map("get" -> 1L, "put" -> 1L)
    requests(store.cancelRequested("run1")) shouldBe Map("get" -> 1L)
    // No commit when there is nothing to clear
    requests(store.clearCancelRequest("run1")) shouldBe Map("get" -> 1L)
    requests(store.get("old1")) shouldBe Map("get" -> 1L)
    // The lease of each running run
    requests(store.list()) shouldBe Map("get" -> 2L)
    requests(store.latestRunOf("FlowA")) shouldBe Map("get" -> 2L)
  }

  test("refuse a location of another format or with other data") {
    def failure(storage: LogStorage): StatusCode =
      intercept[WvletLangException](LogFlowRunStore(storage)).statusCode
    val newer = MemoryLogStorage()
    newer.put("format.json", """{"format":"wvlet-flow-runs","version":2}""".getBytes("UTF-8"))
    failure(newer) shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
    val database = MemoryLogStorage()
    database.put(LogStorage.logPath(1), Array[Byte](1))
    failure(database) shouldBe StatusCode.INVALID_ARGUMENT
    database.read("format.json") shouldBe None
    val empty = MemoryLogStorage()
    LogCatalog.create(empty)
    failure(empty) shouldBe StatusCode.INVALID_ARGUMENT
    empty.read("format.json") shouldBe None
  }

end LogFlowRunStoreTest

/** The run store contract on a log in a shared folder */
class LocalLogFlowRunStoreTest extends FlowRunStoreSuite:

  override protected def withStorage(body: (() => FlowRunStore) => Unit): Unit =
    val dir = Files.createTempDirectory("wv-flow-store-log").resolve("runs")
    body(() => LogFlowRunStore(LocalLogStorage(dir.toString)))
