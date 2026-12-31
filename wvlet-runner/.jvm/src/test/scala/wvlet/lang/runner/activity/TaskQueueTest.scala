package wvlet.lang.runner.activity

import wvlet.uni.test.UniTest

import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import scala.util.Using

class TaskQueueTest extends UniTest:

  private def newQueue(): TaskQueue = TaskQueue(InMemoryItemStore())

  private def newTask(activityType: String, attemptId: String): PendingTask = PendingTask(
    activityType = activityType,
    invocationId = s"inv-${attemptId}",
    attemptId = attemptId,
    input = Map.empty,
    config = ActivityConfig(),
    enqueuedAtMillis = System.currentTimeMillis()
  )

  test("poll returns None when queue is empty") {
    val q      = newQueue()
    val result = q.poll(List("agent.test"), "worker-1", timeoutMillis = 0)
    result shouldBe None
    q.pendingCount shouldBe 0
    q.activeCount shouldBe 0
  }

  test("enqueue and poll a matching task") {
    val q    = newQueue()
    val task = PendingTask(
      activityType = "agent.investigate",
      invocationId = "inv-1",
      attemptId = "attempt-1",
      input = Map("item" -> "customer-42"),
      config = ActivityConfig(timeoutMillis = Some(30000L), heartbeatMillis = Some(5000L)),
      enqueuedAtMillis = System.currentTimeMillis()
    )
    q.enqueue(task)
    q.pendingCount shouldBe 1

    val polled = q.poll(List("agent.investigate"), "worker-1", timeoutMillis = 0)
    polled.isDefined shouldBe true
    polled.get.attemptId shouldBe "attempt-1"
    polled.get.activityType shouldBe "agent.investigate"

    q.pendingCount shouldBe 0
    q.activeCount shouldBe 1
  }

  test("poll skips tasks with non-matching activity type") {
    val q = newQueue()
    q.enqueue(newTask("agent.summarize", "attempt-2"))

    val result = q.poll(List("agent.investigate"), "worker-1", timeoutMillis = 0)
    result shouldBe None
    q.pendingCount shouldBe 1
  }

  test("poll matches any of the worker's declared activity types") {
    val q = newQueue()
    q.enqueue(newTask("agent.summarize", "attempt-3"))

    val result = q.poll(List("agent.investigate", "agent.summarize"), "worker-1", timeoutMillis = 0)
    result.isDefined shouldBe true
    result.get.activityType shouldBe "agent.summarize"
  }

  test("reportResult accepts valid attempt") {
    val q    = newQueue()
    val task = newTask("agent.test", "attempt-4")
    q.enqueue(task)
    q.poll(List("agent.test"), "worker-1", timeoutMillis = 0)

    val accepted = q.reportResult("attempt-4", "completed", Some("""{"ok":"true"}"""), None)
    accepted shouldBe true
    q.activeCount shouldBe 0
  }

  test("reportResult rejects unknown attempt") {
    val q        = newQueue()
    val rejected = q.reportResult("nonexistent-attempt", "completed", None, None)
    rejected shouldBe false
  }

  test("heartbeat returns continue for active attempt") {
    val q = newQueue()
    q.enqueue(newTask("agent.test", "attempt-5"))
    q.poll(List("agent.test"), "worker-1", timeoutMillis = 0)

    val action = q.heartbeat("attempt-5")
    action shouldBe "continue"
  }

  test("heartbeat returns cancel after cancellation requested") {
    val q = newQueue()
    q.enqueue(newTask("agent.test", "attempt-6"))
    q.poll(List("agent.test"), "worker-1", timeoutMillis = 0)
    q.requestCancel("attempt-6")

    val action = q.heartbeat("attempt-6")
    action shouldBe "cancel"
  }

  test("heartbeat returns unknown for inactive attempt") {
    val q      = newQueue()
    val action = q.heartbeat("nonexistent")
    action shouldBe "unknown"
  }

  test("multiple tasks dispatched in FIFO order") {
    val q = newQueue()
    for i <- 1 to 5 do
      q.enqueue(
        PendingTask(
          activityType = "agent.test",
          invocationId = s"inv-fifo-${i}",
          attemptId = s"attempt-fifo-${i}",
          input = Map("order" -> i.toString),
          config = ActivityConfig(),
          enqueuedAtMillis = System.currentTimeMillis()
        )
      )

    q.pendingCount shouldBe 5

    for i <- 1 to 5 do
      val polled = q.poll(List("agent.test"), "worker-1", timeoutMillis = 0)
      polled.isDefined shouldBe true
      polled.get.attemptId shouldBe s"attempt-fifo-${i}"

    q.pendingCount shouldBe 0
    q.activeCount shouldBe 5
  }

  /** A store whose next write of a result or a claim fails as if its disk were full */
  private class FailingStore extends InMemoryItemStore:
    @volatile
    var failures = 0

    var onFailure: () => Unit = () => ()

    private def failOnce(): Unit =
      if failures > 0 then
        failures -= 1
        onFailure()
        throw IllegalStateException("disk is full")

    override def saveItem(record: ItemRecord): Unit =
      failOnce()
      super.saveItem(record)

    override def claimItem(
        itemId: String,
        attemptId: String,
        workerId: String,
        startedAtMillis: Long,
        leaseExpiresAtMillis: Long
    ): Boolean =
      failOnce()
      super.claimItem(itemId, attemptId, workerId, startedAtMillis, leaseExpiresAtMillis)

    override def reportResult(
        itemId: String,
        attemptId: String,
        state: String,
        output: Option[String],
        error: Option[String],
        finishedAtMillis: Long
    ): Boolean =
      failOnce()
      super.reportResult(itemId, attemptId, state, output, error, finishedAtMillis)

  end FailingStore

  private def taskOf(n: Int): PendingTask = PendingTask(
    activityType = "agent.test",
    invocationId = s"inv-${n}",
    attemptId = s"attempt-${n}",
    input = Map.empty,
    config = ActivityConfig(),
    enqueuedAtMillis = 0L
  )

  private def poll(q: TaskQueue): Option[String] = q
    .poll(List("agent.test"), "worker-1", timeoutMillis = 0)
    .map(_.attemptId)

  test("keep a task and its attempt when the store fails once") {
    val store = FailingStore()
    val q     = TaskQueue(store)
    store.failures = 1
    intercept[IllegalStateException](q.dispatch(taskOf(1), () => ()))
    val result = q.dispatch(taskOf(1), () => ())
    q.enqueue(taskOf(2))

    store.failures = 1
    intercept[IllegalStateException](poll(q))
    // In the same order as before
    poll(q) shouldBe Some("attempt-1")

    store.failures = 1
    intercept[IllegalStateException](q.reportResult("attempt-1", "completed", None, None))
    result.isDone shouldBe false
    q.heartbeat("attempt-1") shouldBe "continue"
    q.reportResult("attempt-1", "completed", None, None) shouldBe true
    result.getNow(null) shouldBe ActivityResult.Completed(Map.empty)
  }

  test("expire each lost attempt although the store fails for one") {
    val store   = FailingStore()
    var now     = 0L
    val q       = TaskQueue(store, defaultLeaseMillis = 1000L, clock = () => now)
    val results = (1 to 3).map(n => q.dispatch(taskOf(n), () => ()))
    (1 to 3).foreach(_ => poll(q).isDefined shouldBe true)
    now = 2000L
    store.failures = 1
    q.expireLeases().size shouldBe 2
    q.activeCount shouldBe 1
    q.expireLeases().size shouldBe 1
    results.forall(_.isDone) shouldBe true

    // A late result still counts, but not forever
    q.reportResult("attempt-1", "completed", None, None) shouldBe true
    now += 25 * 60 * 60 * 1000L
    q.expireLeases() shouldBe Nil
    q.reportResult("attempt-2", "completed", None, None) shouldBe false
  }

  test("keep a cancel request that arrives while the store fails to write a report") {
    val store = FailingStore()
    val q     = TaskQueue(store)
    q.enqueue(taskOf(1))
    poll(q) shouldBe Some("attempt-1")
    store.failures = 1
    store.onFailure = () => q.requestCancel("attempt-1")
    intercept[IllegalStateException](q.reportResult("attempt-1", "completed", None, None))
    q.heartbeat("attempt-1") shouldBe "cancel"
  }

  test("never run a cancelled task, also when the store can't record it") {
    val store  = FailingStore()
    val q      = TaskQueue(store)
    val result = q.dispatch(taskOf(1), () => ())
    store.failures = 1
    q.requestCancel("attempt-1") shouldBe true
    result.getNow(null) shouldBe ActivityResult.Cancelled
    poll(q) shouldBe None
    store.getItem("inv-1").map(_.state) shouldBe Some("queued")
    q.expireLeases() shouldBe Nil
    store.getItem("inv-1").map(_.state) shouldBe Some("cancelled")
  }

  test("wake a waiting poll when a task is enqueued") {
    val q      = newQueue()
    val polled = CompletableFuture[Option[PendingTask]]()
    val poller = Thread { () =>
      polled.complete(q.poll(List("agent.test"), "worker-1", 30_000L))
      ()
    }
    poller.setDaemon(true)
    poller.start()
    val deadline = System.currentTimeMillis() + 10_000
    while poller.getState != Thread.State.TIMED_WAITING && System.currentTimeMillis() < deadline do
      Thread.sleep(5)
    q.enqueue(newTask("agent.test", "woken"))
    polled.get(10, TimeUnit.SECONDS).map(_.attemptId) shouldBe Some("woken")
  }

  test("report a worker's failure to the store and the caller") {
    val q       = newQueue()
    val task    = newTask("agent.test", "failing")
    val outcome = q.dispatch(task, () => ())
    q.poll(List("agent.test"), "worker-1", timeoutMillis = 0).isDefined shouldBe true
    q.reportResult("failing", "failed", None, Some("boom")) shouldBe true
    outcome.get(10, TimeUnit.SECONDS) shouldBe ActivityResult.Failed("boom")
    q.store.getItem(task.invocationId).map(r => (r.state, r.error)) shouldBe
      Some(("failed", Some("boom")))
  }

  test("expire leases in the background") {
    Using.resource(TaskQueue(InMemoryItemStore(), defaultLeaseMillis = 1L)) { q =>
      q.startLeaseSweeper(10L)
      val outcome = q.dispatch(newTask("agent.test", "lost"), () => ())
      q.poll(List("agent.test"), "worker-1", timeoutMillis = 0).isDefined shouldBe true
      outcome.get(10, TimeUnit.SECONDS) match
        case ActivityResult.Uncertain(_) =>
        case other                       =>
          fail(s"Expected Uncertain, but got ${other}")
    }
  }

end TaskQueueTest
