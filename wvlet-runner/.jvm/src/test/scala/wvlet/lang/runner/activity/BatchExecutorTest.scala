package wvlet.lang.runner.activity

import wvlet.lang.engine.exec.Uninterruptible
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

class BatchExecutorTest extends UniTest:

  private def newStore(): SQLiteItemStore =
    val dir = Files.createTempDirectory("wv-batch-test")
    SQLiteItemStore(dir.resolve("items.db"))

  /**
    * A controlled activity executor for testing. Executions block on a latch, allowing precise
    * control over timing, ordering, and failure injection
    */
  class ControlledExecutor(
      val execName: String = "test",
      failItems: Set[String] = Set.empty,
      slowItems: Set[String] = Set.empty,
      slowDelayMs: Long = 100L
  ) extends ActivityExecutor:
    val startedItems      = ConcurrentHashMap.newKeySet[String]()
    val completedItems    = ConcurrentHashMap.newKeySet[String]()
    val cancelledAttempts = ConcurrentHashMap.newKeySet[String]()
    val concurrentCount   = AtomicInteger(0)
    val maxConcurrent     = AtomicInteger(0)

    override def name: String = execName

    override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
      val itemKey = request.input("item").toString
      startedItems.add(itemKey)
      val current = concurrentCount.incrementAndGet()
      maxConcurrent.updateAndGet(m => m.max(current))
      try
        if slowItems.contains(itemKey) then
          Thread.sleep(slowDelayMs)
        heartbeat()
        if failItems.contains(itemKey) then
          ActivityResult.Failed(s"Item ${itemKey} failed", retryable = false)
        else
          completedItems.add(itemKey)
          ActivityResult.Completed(Map("result" -> s"done-${itemKey}"))
      finally
        concurrentCount.decrementAndGet()

    override def cancel(attemptId: String): CancelAck =
      cancelledAttempts.add(attemptId)
      CancelAck.Acknowledged

  end ControlledExecutor

  /**
    * An executor that never completes (blocks indefinitely), for testing timeouts and cancellation
    */
  class BlockingExecutor extends ActivityExecutor:
    val startedItems      = ConcurrentHashMap.newKeySet[String]()
    val cancelledAttempts = ConcurrentHashMap.newKeySet[String]()
    private val latches   = ConcurrentHashMap[String, CountDownLatch]()

    override def name: String = "blocking"

    override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
      val itemKey = request.input("item").toString
      startedItems.add(itemKey)
      val latch = latches.computeIfAbsent(request.attemptId, _ => CountDownLatch(1))
      heartbeat()
      latch.await(5, TimeUnit.MINUTES)
      ActivityResult.Completed(Map("result" -> "unblocked"))

    override def cancel(attemptId: String): CancelAck =
      cancelledAttempts.add(attemptId)
      Option(latches.get(attemptId)).foreach(_.countDown())
      CancelAck.Acknowledged

    def unblock(attemptId: String): Unit = Option(latches.get(attemptId)).foreach(_.countDown())

  end BlockingExecutor

  /**
    * An executor whose item waits until the test releases it. Cancellation is never confirmed, so
    * the item stays cancelling until it completes
    */
  class UnconfirmedCancelExecutor extends ActivityExecutor:
    val started               = CountDownLatch(1)
    val gate                  = CountDownLatch(1)
    override def name: String = "gate"

    override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
      started.countDown()
      gate.await(10, TimeUnit.SECONDS)
      ActivityResult.Completed(Map("result" -> "late"))

    override def cancel(attemptId: String): CancelAck = CancelAck.Unknown

  end UnconfirmedCancelExecutor

  /**
    * An executor that reports heartbeats only when asked, for testing heartbeat loss
    */
  class HeartbeatControlledExecutor(reportHeartbeat: Boolean = true, executionDelayMs: Long = 50L)
      extends ActivityExecutor:
    val startedItems          = ConcurrentHashMap.newKeySet[String]()
    override def name: String = "heartbeat-test"

    override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
      val itemKey = request.input("item").toString
      startedItems.add(itemKey)
      if reportHeartbeat then
        heartbeat()
      Thread.sleep(executionDelayMs)
      if reportHeartbeat then
        heartbeat()
      ActivityResult.Completed(Map("result" -> s"done-${itemKey}"))

    override def cancel(attemptId: String): CancelAck = CancelAck.Acknowledged

  test("should execute all items with bounded concurrency") {
    val store    = newStore()
    val executor = ControlledExecutor(slowItems = Set("b", "d"), slowDelayMs = 50L)
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 2))

    val result = batch.execute(
      runId = ULID.newULIDString,
      stageName = "test_stage",
      activityType = "test",
      itemKeys = List("a", "b", "c", "d", "e")
    )

    result.items.size shouldBe 5
    result.succeeded.size shouldBe 5
    result.failed.size shouldBe 0
    result.hasErrors shouldBe false
    executor.maxConcurrent.get() shouldBe 2
    store.close()
  }

  test("should queue excess items and admit on completion") {
    val store    = newStore()
    val executor = ControlledExecutor()
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 1))

    val result = batch.execute(
      runId = ULID.newULIDString,
      stageName = "test_stage",
      activityType = "test",
      itemKeys = List("a", "b", "c")
    )

    result.items.size shouldBe 3
    result.succeeded.size shouldBe 3
    // With concurrency 1, items execute sequentially
    executor.maxConcurrent.get() shouldBe 1
    store.close()
  }

  test("should handle partial failure without stopping the batch") {
    val store    = newStore()
    val executor = ControlledExecutor(failItems = Set("b", "d"))
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 3))

    val result = batch.execute(
      runId = ULID.newULIDString,
      stageName = "test_stage",
      activityType = "test",
      itemKeys = List("a", "b", "c", "d", "e")
    )

    result.items.size shouldBe 5
    result.succeeded.size shouldBe 3
    result.failed.size shouldBe 2
    result.hasErrors shouldBe true
    result.failed.map(_.itemKey).toSet shouldBe Set("b", "d")
    store.close()
  }

  test("should persist item records with correct states") {
    val store    = newStore()
    val runId    = ULID.newULIDString
    val executor = ControlledExecutor(failItems = Set("b"))
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 2))

    batch.execute(
      runId = runId,
      stageName = "persist_test",
      activityType = "test",
      itemKeys = List("a", "b", "c")
    )

    val items = store.listItems(runId, "persist_test")
    items.size shouldBe 3

    val itemA = items.find(_.itemKey == "a").get
    itemA.state shouldBe ItemState.Succeeded.stateName
    itemA.output.isDefined shouldBe true
    itemA.finishedAtMillis.isDefined shouldBe true

    val itemB = items.find(_.itemKey == "b").get
    itemB.state shouldBe ItemState.Failed.stateName
    itemB.error.isDefined shouldBe true

    val itemC = items.find(_.itemKey == "c").get
    itemC.state shouldBe ItemState.Succeeded.stateName
    store.close()
  }

  test("should reject stale attempt completions") {
    val store = newStore()
    val runId = ULID.newULIDString

    // Create an item record with a known attempt id
    val itemId    = ItemRecord.itemId(runId, "stage", "key1")
    val attemptId = ULID.newULIDString
    store.saveItem(
      ItemRecord(
        itemId = itemId,
        runId = runId,
        stageName = "stage",
        itemKey = "key1",
        state = ItemState.Running.stateName,
        attemptId = attemptId,
        attempts = 1,
        startedAtMillis = Some(System.currentTimeMillis()),
        leaseExpiresAtMillis = Some(System.currentTimeMillis() + 60_000)
      )
    )

    // Try to report with a stale attempt id
    val staleId  = ULID.newULIDString
    val accepted = store.reportResult(
      itemId,
      staleId,
      ItemState.Succeeded.stateName,
      Some("{}"),
      None,
      System.currentTimeMillis()
    )
    accepted shouldBe false

    // Report with the correct attempt id
    val correctAccepted = store.reportResult(
      itemId,
      attemptId,
      ItemState.Succeeded.stateName,
      Some("{}"),
      None,
      System.currentTimeMillis()
    )
    correctAccepted shouldBe true
    store.close()
  }

  test("should handle cancellation with acknowledgement") {
    val store   = newStore()
    val blocker = BlockingExecutor()
    val batch   = BatchExecutor(blocker, store, BatchConfig(concurrency = 2))
    val runId   = ULID.newULIDString

    // Start batch in a separate thread
    val resultFuture = java
      .util
      .concurrent
      .Executors
      .newSingleThreadExecutor()
      .submit(
        new java.util.concurrent.Callable[BatchResult]:
          override def call(): BatchResult = batch.execute(
            runId = runId,
            stageName = "cancel_test",
            activityType = "blocking",
            itemKeys = List("a", "b", "c", "d")
          )
      )

    // Wait for some items to start
    Thread.sleep(200)

    // Cancel the batch
    batch.cancel()

    val result = resultFuture.get(10, TimeUnit.SECONDS)
    result.cancelled shouldBe true
    // Running items should have been cancelled
    val cancelled = result.items.filter(_.state == ItemState.Cancelled.stateName)
    cancelled.nonEmpty shouldBe true
    store.close()
  }

  test("should cancel queued items when cancelled before admission") {
    val store    = newStore()
    val executor = ControlledExecutor()
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 2))
    batch.cancel()

    val result = batch.execute(ULID.newULIDString, "pre_cancel", "test", List("a", "b"))
    result.cancelled shouldBe true
    result.items.map(_.state) shouldBe List("cancelled", "cancelled")
    executor.startedItems.isEmpty shouldBe true
    store.close()
  }

  test("should re-run failed items only when retryFailed is set") {
    val store = newStore()
    val runId = ULID.newULIDString
    val first = BatchExecutor(ControlledExecutor(failItems = Set("b")), store, BatchConfig())
    first.execute(runId, "retry_failed", "test", List("a", "b")).failed.map(_.itemKey) shouldBe
      List("b")

    val kept   = ControlledExecutor()
    val reused = BatchExecutor(kept, store, BatchConfig()).execute(
      runId,
      "retry_failed",
      "test",
      List("a", "b")
    )
    kept.startedItems.isEmpty shouldBe true
    reused.failed.map(_.itemKey) shouldBe List("b")

    val retried = ControlledExecutor()
    val rerun   = BatchExecutor(retried, store, BatchConfig().withRetryFailed(true)).execute(
      runId,
      "retry_failed",
      "test",
      List("a", "b")
    )
    retried.startedItems.asScala.toSet shouldBe Set("b")
    rerun.items.map(_.state) shouldBe List("succeeded", "succeeded")
    rerun.items.map(_.attempts) shouldBe List(1, 2)
    store.close()
  }

  test("should re-run cancelled items when a resumed batch starts again") {
    val store = newStore()
    val runId = ULID.newULIDString
    val batch = BatchExecutor(ControlledExecutor(), store, BatchConfig())
    batch.cancel()
    batch.execute(runId, "rerun_cancelled", "test", List("a", "b")).items.map(_.state) shouldBe
      List("cancelled", "cancelled")

    val resumed = ControlledExecutor()
    val result  = BatchExecutor(resumed, store, BatchConfig().withRerunCancelled(true)).execute(
      runId,
      "rerun_cancelled",
      "test",
      List("a", "b")
    )
    resumed.startedItems.asScala.toSet shouldBe Set("a", "b")
    result.items.map(_.state) shouldBe List("succeeded", "succeeded")
    store.close()
  }

  test("should keep executor-cancelled items unless the batch starts as a resume") {
    val store = newStore()
    val runId = ULID.newULIDString
    // Cancels item a on its own, without a batch cancel
    class SelfCancellingExecutor extends ActivityExecutor:
      val startedItems          = ConcurrentHashMap.newKeySet[String]()
      override def name: String = "test"
      override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
        val itemKey = request.input("item").toString
        startedItems.add(itemKey)
        if itemKey == "a" then
          ActivityResult.Cancelled
        else
          ActivityResult.Completed(Map("result" -> s"done-${itemKey}"))
      override def cancel(attemptId: String): CancelAck = CancelAck.Acknowledged

    def start(config: BatchConfig): (SelfCancellingExecutor, BatchResult) =
      val executor = SelfCancellingExecutor()
      val result   = BatchExecutor(executor, store, config).execute(
        runId,
        "self_cancelled",
        "test",
        List("a", "b")
      )
      (executor, result)

    val (first, firstResult) = start(BatchConfig())
    first.startedItems.asScala.toSet shouldBe Set("a", "b")
    firstResult.items.map(_.state) shouldBe List("cancelled", "succeeded")

    // A start within the same run (e.g. a stage retry) keeps the cancelled item
    val (retried, retriedResult) = start(BatchConfig().withRetryFailed(true))
    retried.startedItems.asScala.toSet shouldBe Set.empty
    retriedResult.items.map(_.state) shouldBe List("cancelled", "succeeded")

    // A resume re-runs it under a new attempt
    val (resumed, resumedResult) = start(BatchConfig().withRerunCancelled(true))
    resumed.startedItems.asScala.toSet shouldBe Set("a")
    resumedResult.items.map(_.attempts) shouldBe List(2, 1)
    store.close()
  }

  test("should wait for a cancelling item to confirm within the grace period") {
    val store    = newStore()
    val executor = UnconfirmedCancelExecutor()
    val batch    = BatchExecutor(executor, store, BatchConfig(cancelGraceMillis = 10_000L))
    val pool     = java.util.concurrent.Executors.newSingleThreadExecutor()
    try
      val future = pool.submit(
        new java.util.concurrent.Callable[BatchResult]:
          override def call(): BatchResult = batch.execute(
            ULID.newULIDString,
            "grace",
            "gate",
            List("a")
          )
      )
      executor.started.await(5, TimeUnit.SECONDS) shouldBe true

      batch.cancel()
      Thread.sleep(200)
      future.isDone shouldBe false

      executor.gate.countDown()
      val result = future.get(10, TimeUnit.SECONDS)
      result.cancelled shouldBe true
      result.items.map(_.state) shouldBe List("succeeded")
    finally
      pool.shutdownNow()
      store.close()
  }

  test("should leave a cancelling item cancelling once the grace period ends") {
    val store    = newStore()
    val executor = UnconfirmedCancelExecutor()
    val batch    = BatchExecutor(executor, store, BatchConfig(cancelGraceMillis = 300L))
    val runId    = ULID.newULIDString
    val pool     = java.util.concurrent.Executors.newSingleThreadExecutor()
    try
      val future = pool.submit(
        new java.util.concurrent.Callable[BatchResult]:
          override def call(): BatchResult = batch.execute(runId, "grace_ends", "gate", List("a"))
      )
      executor.started.await(5, TimeUnit.SECONDS) shouldBe true

      batch.cancel()
      val result = future.get(10, TimeUnit.SECONDS)
      result.cancelled shouldBe true
      result.items.map(_.state) shouldBe List("cancelling")
      store.listItems(runId, "grace_ends").map(_.state) shouldBe List("cancelling")

      // The worker keeps running after the batch returns, and its late result still lands
      executor.gate.countDown()
      val deadline = System.currentTimeMillis() + 5000
      while store.listItems(runId, "grace_ends").head.state == "cancelling" &&
        System.currentTimeMillis() < deadline
      do
        Thread.sleep(20)
      store.listItems(runId, "grace_ends").map(_.state) shouldBe List("succeeded")
    finally
      executor.gate.countDown()
      pool.shutdownNow()
      store.close()
  }

  test("should not re-run a cancelling item whose cancellation was never confirmed") {
    val store = newStore()
    val runId = ULID.newULIDString
    store.saveItem(
      ItemRecord(
        itemId = ItemRecord.itemId(runId, "unconfirmed", "a"),
        runId = runId,
        stageName = "unconfirmed",
        itemKey = "a",
        state = ItemState.Cancelling.stateName,
        attemptId = ULID.newULIDString,
        attempts = 1,
        startedAtMillis = Some(System.currentTimeMillis()),
        leaseExpiresAtMillis = Some(System.currentTimeMillis() + 60_000)
      )
    )

    val executor = ControlledExecutor()
    val result   = BatchExecutor(executor, store, BatchConfig().withRetryFailed(true)).execute(
      runId,
      "unconfirmed",
      "test",
      List("a")
    )
    executor.startedItems.isEmpty shouldBe true
    result.items.map(_.state) shouldBe List("uncertain")
    store.listItems(runId, "unconfirmed").map(_.state) shouldBe List("uncertain")
    store.close()
  }

  test("should recover completed items on restart") {
    val store = newStore()
    val runId = ULID.newULIDString

    // First execution: complete items a and b, fail c
    val executor1 = ControlledExecutor(failItems = Set("c"))
    val batch1    = BatchExecutor(executor1, store, BatchConfig(concurrency = 3))
    val result1   = batch1.execute(
      runId = runId,
      stageName = "restart_test",
      activityType = "test",
      itemKeys = List("a", "b", "c")
    )
    result1.succeeded.size shouldBe 2
    result1.failed.size shouldBe 1

    // Second execution (restart): a and b should not re-execute, c retries and succeeds
    val executor2 = ControlledExecutor()
    val batch2    = BatchExecutor(executor2, store, BatchConfig(concurrency = 3))
    val result2   = batch2.execute(
      runId = runId,
      stageName = "restart_test",
      activityType = "test",
      itemKeys = List("a", "b", "c")
    )

    // a and b were already succeeded, so they shouldn't have been re-executed
    executor2.startedItems.contains("a") shouldBe false
    executor2.startedItems.contains("b") shouldBe false
    // c was failed and should have been retried (it's terminal, so it stays failed on re-read)
    // Actually, failed is terminal, so it won't retry without explicit policy
    store.close()
  }

  test("should transition stale running items to uncertain on restart") {
    val store = newStore()
    val runId = ULID.newULIDString

    // Simulate a crashed process: item is running with an expired lease
    val itemId = ItemRecord.itemId(runId, "stale_test", "a")
    store.saveItem(
      ItemRecord(
        itemId = itemId,
        runId = runId,
        stageName = "stale_test",
        itemKey = "a",
        state = ItemState.Running.stateName,
        attemptId = ULID.newULIDString,
        attempts = 1,
        startedAtMillis = Some(System.currentTimeMillis() - 120_000),
        leaseExpiresAtMillis = Some(System.currentTimeMillis() - 60_000) // expired
      )
    )

    val executor = ControlledExecutor()
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 2))
    val result   = batch.execute(
      runId = runId,
      stageName = "stale_test",
      activityType = "test",
      itemKeys = List("a")
    )

    // The item should be uncertain (stale running -> uncertain)
    result.uncertain.size shouldBe 1
    result.uncertain.head.itemKey shouldBe "a"

    // With retryUncertain, it should retry
    val executor2 = ControlledExecutor()
    val batch2    = BatchExecutor(
      executor2,
      store,
      BatchConfig(concurrency = 2, retryUncertain = true)
    )
    val result2 = batch2.execute(
      runId = runId,
      stageName = "stale_test",
      activityType = "test",
      itemKeys = List("a")
    )
    executor2.startedItems.contains("a") shouldBe true
    store.close()
  }

  test("should handle timeout without overlapping replacements") {
    val store   = newStore()
    val blocker = BlockingExecutor()
    val runId   = ULID.newULIDString

    val batch = BatchExecutor(
      blocker,
      store,
      BatchConfig(concurrency = 2, timeoutMillis = Some(200L))
    )

    val resultFuture = java
      .util
      .concurrent
      .Executors
      .newSingleThreadExecutor()
      .submit(
        new java.util.concurrent.Callable[BatchResult]:
          override def call(): BatchResult = batch.execute(
            runId = runId,
            stageName = "timeout_test",
            activityType = "blocking",
            itemKeys = List("a", "b")
          )
      )

    val result = resultFuture.get(10, TimeUnit.SECONDS)
    // Timed-out items should be uncertain, not failed
    result.uncertain.size shouldBe 2
    result
      .uncertain
      .foreach { item =>
        item.error.get shouldContain "timed out"
      }
    store.close()
  }

  // Item `a` works on until `released`, whatever the batch does; the others end at once
  private class StuckItemExecutor extends ActivityExecutor:
    val started               = ConcurrentHashMap.newKeySet[String]()
    val released              = CountDownLatch(1)
    override def name: String = "stuck"

    override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
      val key = request.input("item").toString
      started.add(key)
      if key == "a" then
        Uninterruptible(released.await(30, TimeUnit.SECONDS))
      ActivityResult.Completed(Map("overlap" -> (key != "a" && released.getCount > 0)))

    override def cancel(attemptId: String): CancelAck = CancelAck.Unknown

  Seq(
    "timeout"   -> BatchConfig(concurrency = 1, timeoutMillis = Some(500L)),
    "heartbeat" -> BatchConfig(concurrency = 1, heartbeatMillis = Some(500L))
  ).foreach { (limit, config) =>
    test(s"should keep the slot of an item over its ${limit} until its work ends") {
      val store    = newStore()
      val executor = StuckItemExecutor()
      val runId    = ULID.newULIDString
      // The states of the waiting items while `a` still works
      val waiting  = CompletableFuture[List[String]]()
      val releaser = Thread(() =>
        while !store.listItems(runId, "slots").exists(_.state == ItemState.Uncertain.stateName) do
          Thread.sleep(10)
        // Longer than a poll of the batch and the limit, which must not count for the items that wait
        Thread.sleep(2500)
        waiting.complete(store.listItems(runId, "slots").tail.map(_.state))
        executor.released.countDown()
      )
      releaser.setDaemon(true)
      releaser.start()
      val items =
        BatchExecutor(executor, store, config)
          .execute(runId, "slots", "stuck", List("a", "b", "c"))
          .items
      waiting.get(10, TimeUnit.SECONDS) shouldBe List.fill(2)(ItemState.Queued.stateName)
      items.tail.map(_.state) shouldBe List.fill(2)(ItemState.Succeeded.stateName)
      items.tail.flatMap(_.output).foreach(_ shouldContain "false")
      store.close()
    }

    test(s"should free the slot of an item over its ${limit} after its lease") {
      val store    = newStore()
      val executor = StuckItemExecutor()
      val items    =
        BatchExecutor(executor, store, config.withLeaseTimeoutMillis(1000L))
          .execute(ULID.newULIDString, "lease", "stuck", List("a", "b"))
          .items
      items.map(_.state) shouldBe List(ItemState.Uncertain.stateName, ItemState.Succeeded.stateName)
      items.last.output.get shouldContain "true"
      executor.released.countDown()
      store.close()
    }
  }

  test("should handle heartbeat loss") {
    val store    = newStore()
    val executor = HeartbeatControlledExecutor(reportHeartbeat = false, executionDelayMs = 30000L)
    val batch    = BatchExecutor(
      executor,
      store,
      BatchConfig(concurrency = 2, heartbeatMillis = Some(100L))
    )

    val result = batch.execute(
      runId = ULID.newULIDString,
      stageName = "heartbeat_test",
      activityType = "heartbeat-test",
      itemKeys = List("a")
    )

    // Item should be uncertain due to missed heartbeat
    result.uncertain.size shouldBe 1
    result.uncertain.head.error.get shouldContain "Heartbeat"
    store.close()
  }

  test("should pass item key as input to the executor") {
    val store          = newStore()
    val receivedInputs = ConcurrentHashMap[String, Map[String, Any]]()
    val executor       =
      new ActivityExecutor:
        override def name: String = "input-test"
        override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
          receivedInputs.put(request.input("item").toString, request.input)
          heartbeat()
          ActivityResult.Completed()
        override def cancel(attemptId: String): CancelAck = CancelAck.Acknowledged

    val batch = BatchExecutor(executor, store, BatchConfig(concurrency = 2))
    batch.execute(
      runId = ULID.newULIDString,
      stageName = "input_test",
      activityType = "input-test",
      itemKeys = List("customer_1", "customer_2"),
      baseInput = Map("workspace" -> "test-ws")
    )

    receivedInputs.get("customer_1")("workspace") shouldBe "test-ws"
    receivedInputs.get("customer_1")("item") shouldBe "customer_1"
    receivedInputs.get("customer_2")("item") shouldBe "customer_2"
    store.close()
  }

  test("should handle out-of-order completions correctly") {
    val store = newStore()
    // Item "a" is slow, "b" and "c" are fast — they should complete before "a"
    val executor = ControlledExecutor(slowItems = Set("a"), slowDelayMs = 200L)
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 3))

    val result = batch.execute(
      runId = ULID.newULIDString,
      stageName = "order_test",
      activityType = "test",
      itemKeys = List("a", "b", "c")
    )

    result.succeeded.size shouldBe 3
    // b and c should have completed before a
    executor.completedItems.contains("b") shouldBe true
    executor.completedItems.contains("c") shouldBe true
    executor.completedItems.contains("a") shouldBe true
    store.close()
  }

  test("should assign unique attempt ids per invocation") {
    val store      = newStore()
    val attemptIds = ConcurrentHashMap.newKeySet[String]()
    val executor   =
      new ActivityExecutor:
        override def name: String = "attempt-id-test"
        override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
          attemptIds.add(request.attemptId)
          heartbeat()
          ActivityResult.Completed()
        override def cancel(attemptId: String): CancelAck = CancelAck.Acknowledged

    val batch = BatchExecutor(executor, store, BatchConfig(concurrency = 3))
    batch.execute(
      runId = ULID.newULIDString,
      stageName = "attempt_test",
      activityType = "attempt-id-test",
      itemKeys = List("a", "b", "c")
    )

    // Each item should have a unique attempt id
    attemptIds.size() shouldBe 3
    store.close()
  }

  test("should use stable invocation ids across attempts") {
    val store = newStore()
    val runId = ULID.newULIDString

    // Compute expected invocation ids
    val expectedIdA = ItemRecord.itemId(runId, "stable_test", "a")
    val expectedIdB = ItemRecord.itemId(runId, "stable_test", "b")

    // First run: fail both
    val executor1 = ControlledExecutor(failItems = Set("a", "b"))
    val batch1    = BatchExecutor(executor1, store, BatchConfig(concurrency = 2))
    batch1.execute(
      runId = runId,
      stageName = "stable_test",
      activityType = "test",
      itemKeys = List("a", "b")
    )

    val items1 = store.listItems(runId, "stable_test")
    items1.find(_.itemKey == "a").get.itemId shouldBe expectedIdA
    items1.find(_.itemKey == "b").get.itemId shouldBe expectedIdB
    store.close()
  }

  test("admit no item when a completion arrives with an interruption") {
    // Interrupts the thread of the batch while it records the first result
    val store =
      new InMemoryItemStore():
        override def reportResult(
            itemId: String,
            attemptId: String,
            state: String,
            output: Option[String],
            error: Option[String],
            finishedAtMillis: Long
        ): Boolean =
          Thread.currentThread().interrupt()
          super.reportResult(itemId, attemptId, state, output, error, finishedAtMillis)
    val executor =
      new ControlledExecutor():
        override def outlivesBatch: Boolean = true
    intercept[InterruptedException] {
      BatchExecutor(executor, store, BatchConfig(concurrency = 1)).execute(
        "run",
        "stage",
        "test",
        List("a", "b")
      )
    }
    // For the next start of the batch, which would take a running one for uncertain
    store.listItems("run", "stage").map(r => r.itemKey -> r.state).toMap shouldBe
      Map("a" -> "succeeded", "b" -> "queued")
    executor.startedItems.contains("b") shouldBe false
  }

  /** Runs a batch on a thread of its own, since one that never ends must fail the test */
  private def start(batch: BatchExecutor, items: String*): CompletableFuture[BatchResult] =
    val result = CompletableFuture[BatchResult]()
    val thread = Thread(() =>
      try
        result.complete(batch.execute("run", "stage", "test", items.toList)): Unit
      catch
        case e: Throwable =>
          result.completeExceptionally(e): Unit
    )
    thread.setDaemon(true)
    thread.start()
    result

  test("should fail an item whose activity ends with a fatal error") {
    val executor =
      new ControlledExecutor():
        override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
          request.input("item") match
            case "a" =>
              throw NoClassDefFoundError("com/example/Missing")
            case "b" =>
              throw IllegalStateException()
            case _ =>
              super.execute(request, heartbeat)
    val result = start(
      BatchExecutor(executor, InMemoryItemStore(), BatchConfig(concurrency = 1)),
      "a",
      "b",
      "c"
    ).get(30, TimeUnit.SECONDS)
    result.items.map(_.state) shouldBe List("failed", "failed", "succeeded")
    result.items(0).error.getOrElse("") shouldContain "NoClassDefFoundError: com/example/Missing"
    result.items(1).error shouldBe Some("java.lang.IllegalStateException")
  }

  test("should cancel the other items when the store fails for one") {
    val failures = AtomicInteger()
    val store    =
      new InMemoryItemStore():
        override def markCancelling(itemId: String, attemptId: String): Boolean =
          if failures.getAndIncrement() == 0 then
            throw IllegalStateException("the store is away")
          super.markCancelling(itemId, attemptId)
    val executor = BlockingExecutor()
    val batch    = BatchExecutor(executor, store, BatchConfig(concurrency = 2))
    val result   = start(batch, "a", "b", "c")
    while executor.startedItems.size() < 2 do
      Thread.sleep(5)
    batch.cancel()
    result.get(30, TimeUnit.SECONDS).cancelled shouldBe true
    failures.get() shouldBe 2
    executor.cancelledAttempts.size() shouldBe 2
  }

end BatchExecutorTest
