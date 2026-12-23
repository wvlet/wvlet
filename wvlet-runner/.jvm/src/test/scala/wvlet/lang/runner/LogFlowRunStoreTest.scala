package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.lstore.FaultPlan
import wvlet.lang.lstore.FaultyLogStorage
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogStorage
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
        retrying(store.claimRunSlot(running(id), concurrencyLimit = 1)) shouldBe true
        retrying(stores((i + 1) % 2).claimRunSlot(running(s"late${i}"), 1)) shouldBe false
        retrying(store.save(record(id, "FlowA", FlowRunRecord.STATE_SUCCESS, 100L)))
      }
      val after = LogFlowRunStore(storage).list()
      after.map(_.runId).toSet shouldBe (1 to 20).map(i => s"run${i}").toSet
      after.map(_.state).distinct shouldBe List(FlowRunRecord.STATE_SUCCESS)
    }
  }

  test("let a run claim again when the answer to its first claim was lost") {
    val storage = MemoryLogStorage()
    LogFlowRunStore(storage).claimRunSlot(running("run1"), concurrencyLimit = 1) shouldBe true
    val again = LogFlowRunStore(storage)
    again.claimRunSlot(running("run1"), concurrencyLimit = 1) shouldBe true
    again.claimRunSlot(running("run2"), concurrencyLimit = 1) shouldBe false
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
    val store   = LogFlowRunStore(ObjectLogStorage(objects, "s3://bucket/flow-runs"))
    (1 to LogFlowRunStore.RootInterval * 4).foreach(i => store.save(running(s"run${i % 3}")))
    objects.keys.count(k => k.contains("/roots/0")) shouldBe 2
  }

  test("open from a root and the log after it") {
    val objects = MemoryObjectStore()
    def storage = ObjectLogStorage(objects, "s3://bucket/flow-runs")
    val store   = LogFlowRunStore(storage)
    store.save(running("run0").copy(leaseExpiresAtMillis = Some(500L)))
    store.requestCancel("run0")
    store.refreshLease("run0", None, 1000L)
    (1 to LogFlowRunStore.RootInterval).foreach(i => store.save(running(s"run${i % 7 + 1}")))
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
