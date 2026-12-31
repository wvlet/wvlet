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
package wvlet.lang.runner.activity

import wvlet.lang.engine.exec.Uninterruptible
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * Configuration for a batch (fan-out) execution
  *
  * @param concurrency
  *   Maximum number of items that can execute concurrently within this batch. Excess items queue
  *   until a slot is freed by completion
  * @param timeoutMillis
  *   Per-item timeout. A timed-out item transitions to uncertain (not failed) and does not free its
  *   slot until its attempt ends or a lease of `leaseTimeoutMillis` has passed. The same goes for
  *   an item that missed its heartbeat
  * @param heartbeatMillis
  *   Per-item heartbeat interval. An item that produces no heartbeat within the interval is treated
  *   as a liveness failure
  * @param leaseTimeoutMillis
  *   Liveness lease for each item attempt. On restart, running items whose lease expired transition
  *   to uncertain
  * @param retryUncertain
  *   Whether to automatically retry items in the uncertain state on restart. Defaults to false for
  *   non-idempotent activities
  * @param retryFailed
  *   Whether a batch start re-runs items that failed
  * @param rerunCancelled
  *   Whether a batch start re-runs items that were cancelled. Set when the batch starts as part of
  *   a resumed run, which is the explicit opt-in; a stage retry within the same run keeps them
  * @param cancelGraceMillis
  *   How long a cancelled batch waits for its cancelling items to confirm before it returns. Items
  *   still cancelling then stay cancelling in the store
  */
case class BatchConfig(
    concurrency: Int = 4,
    timeoutMillis: Option[Long] = None,
    heartbeatMillis: Option[Long] = None,
    leaseTimeoutMillis: Long = 60_000L,
    retryUncertain: Boolean = false,
    retryFailed: Boolean = false,
    rerunCancelled: Boolean = false,
    cancelGraceMillis: Long = 60_000L
):
  def withConcurrency(n: Int): BatchConfig              = copy(concurrency = n)
  def withTimeoutMillis(millis: Long): BatchConfig      = copy(timeoutMillis = Some(millis))
  def withHeartbeatMillis(millis: Long): BatchConfig    = copy(heartbeatMillis = Some(millis))
  def withLeaseTimeoutMillis(millis: Long): BatchConfig = copy(leaseTimeoutMillis = millis)
  def withRetryUncertain(retry: Boolean): BatchConfig   = copy(retryUncertain = retry)
  def withRetryFailed(retry: Boolean): BatchConfig      = copy(retryFailed = retry)
  def withRerunCancelled(rerun: Boolean): BatchConfig   = copy(rerunCancelled = rerun)
  def withCancelGraceMillis(millis: Long): BatchConfig  = copy(cancelGraceMillis = millis)
  def noTimeout(): BatchConfig                          = copy(timeoutMillis = None)
  def noHeartbeat(): BatchConfig                        = copy(heartbeatMillis = None)

/**
  * The result of executing a batch of items
  */
case class BatchResult(stageName: String, items: List[ItemRecord], cancelled: Boolean = false):
  def succeeded: List[ItemRecord] = items.filter(_.state == ItemState.Succeeded.stateName)
  def failed: List[ItemRecord]    = items.filter(_.state == ItemState.Failed.stateName)
  def uncertain: List[ItemRecord] = items.filter(_.state == ItemState.Uncertain.stateName)
  def hasErrors: Boolean          = items.exists(r =>
    r.state == ItemState.Failed.stateName || r.state == ItemState.Uncertain.stateName
  )

/**
  * Orchestrates a fan-out execution: one activity invocation per item, with queued admission and
  * bounded concurrency. Completed items admit the next queued item immediately — no waiting for the
  * slowest sibling.
  *
  * Thread model:
  *   - The caller thread drives the event loop (similar to [[wvlet.lang.runner.FlowExecutor]])
  *   - Worker threads execute activity invocations and post results to a queue
  *   - A timer thread enforces heartbeat and timeout deadlines
  *
  * On restart, the batch executor checks the item store for existing records: completed items are
  * skipped and queued items are re-admitted. An item that was in flight is awaited again when the
  * executor still tracks its attempt ([[ActivityExecutor.canResume]], e.g. a task-queue attempt
  * held by a remote worker); otherwise it transitions to uncertain instead of being re-executed.
  * This provides restart recovery without re-executing completed or possibly-running work.
  *
  * [[cancel]] stops admission, cancels queued items, and waits up to `cancelGraceMillis` for
  * running items to confirm their cancellation. If the calling thread is interrupted instead,
  * running items receive a cancellation request and the interruption propagates without waiting.
  */
class BatchExecutor(
    executor: ActivityExecutor,
    store: ItemStore,
    config: BatchConfig = BatchConfig()
) extends LogSupport:

  @volatile
  private var cancelRequested = false

  /** Request cancellation of this batch. Stops new admission and cancels running items */
  def cancel(): Unit = cancelRequested = true

  /**
    * Records the results of attempts that ended after their batch was interrupted, so that the next
    * batch applies its rerun policies to them
    */
  def recordEnded(runId: String, stageName: String)(
      resultOf: String => Option[ActivityResult]
  ): Unit =
    for
      r <- store.listItems(runId, stageName)
      if !r.isTerminal
      result <- resultOf(r.attemptId)
    do
      reportLate(terminalRecord(r, result))

  /**
    * Reconcile the batch's items with the store when the batch starts (the restart path): reuse
    * terminal items, keep queued items, await in-flight attempts the executor still tracks, mark
    * other in-flight attempts uncertain, and create records for unseen keys. Items whose rerun
    * policy opts in are then reset to queued under a new attempt.
    *
    * The formal model of this step is `batchStart` in formal/WvletFormal/Activity/Protocol.lean.
    *
    * @return
    *   The item records in key order, and the ids of the in-flight items to resume
    */
  private[activity] def recoverItems(
      runId: String,
      stageName: String,
      itemKeys: List[String],
      now: Long
  ): (List[ItemRecord], Set[String]) =
    val existingItems = store.listItems(runId, stageName).map(r => r.itemKey -> r).toMap
    val resumable     = mutable.Set.empty[String]
    val added         = List.newBuilder[ItemRecord]

    // Build the item list: reuse completed items, resume or mark uncertain in-flight items,
    // create new records for unseen keys
    val recovered = itemKeys.map { key =>
      val itemId = ItemRecord.itemId(runId, stageName, key)
      existingItems.get(key) match
        case Some(r) if r.isTerminal =>
          r
        case Some(r) if executor.canResume(r.attemptId) =>
          resumable += r.itemId
          r
        case Some(r) if r.state == ItemState.Queued.stateName =>
          r
        case Some(r) =>
          // The attempt was in flight when the batch stopped and nobody tracks it anymore: its
          // outcome is unknown, so it must not be re-executed blindly
          val reason =
            if r.isStaleAt(now) then
              "Lease expired while the batch was not running"
            else
              "Attempt was in flight when the batch restarted"
          val uncertain = r.copy(
            state = ItemState.Uncertain.stateName,
            error = Some(reason),
            finishedAtMillis = Some(now),
            leaseExpiresAtMillis = None
          )
          if store.reportResult(r.itemId, r.attemptId, uncertain.state, None, uncertain.error, now)
          then
            uncertain
          else
            store.getItem(r.itemId).getOrElse(uncertain)
        case None =>
          val record = ItemRecord(
            itemId = itemId,
            runId = runId,
            stageName = stageName,
            itemKey = key,
            state = ItemState.Queued.stateName,
            attemptId = ULID.newULIDString,
            attempts = 0
          )
          added += record
          record
      end match
    }
    store.saveItems(added.result())

    // Items that a batch start runs again under a new attempt when their policy opts in:
    // cancelled items on a resume, failed and uncertain items per their retry setting
    def rerunnable(r: ItemRecord): Boolean =
      ItemState.fromString(r.state) match
        case Some(ItemState.Cancelled) =>
          config.rerunCancelled
        case Some(ItemState.Failed) =>
          config.retryFailed
        case Some(ItemState.Uncertain) =>
          config.retryUncertain
        case _ =>
          false

    val rerun    = List.newBuilder[ItemRecord]
    val allItems = recovered.map { r =>
      if rerunnable(r) then
        val queued = r.copy(
          state = ItemState.Queued.stateName,
          attemptId = ULID.newULIDString,
          output = None,
          error = None,
          finishedAtMillis = None,
          leaseExpiresAtMillis = None
        )
        rerun += queued
        queued
      else
        r
    }
    store.saveItems(rerun.result())

    (allItems, resumable.toSet)

  end recoverItems

  /**
    * Execute the batch: one activity invocation per item key, returning when all items reach a
    * terminal state.
    *
    * @param runId
    *   The flow run id
    * @param stageName
    *   The stage name within the flow
    * @param activityType
    *   The activity type to invoke for each item
    * @param itemKeys
    *   The fan-out values (one per item)
    * @param baseInput
    *   Input parameters shared by all items (the stage's input data); each item additionally gets
    *   `item` bound to its key
    * @return
    *   The batch result with all item records
    */
  def execute(
      runId: String,
      stageName: String,
      activityType: String,
      itemKeys: List[String],
      baseInput: Map[String, Any] = Map.empty
  ): BatchResult =
    val (allItems, recoveredResumable) = recoverItems(
      runId,
      stageName,
      itemKeys,
      System.currentTimeMillis()
    )
    // In-flight attempts the executor still tracks; they are awaited instead of re-executed
    val resumable = mutable.Set.from(recoveredResumable)

    // Split into already-terminal (skip) and pending (queue for execution). The attempts to resume
    // come first, and at once: their work is running already, so that a cancellation must reach it
    val pending = mutable
      .Queue
      .from(
        allItems
          .filterNot(r => ItemState.fromString(r.state).exists(_.isTerminal))
          .sortBy(r => !resumable.contains(r.itemId))
      )

    if pending.isEmpty then
      return BatchResult(stageName, allItems)

    // Event types for the completion queue
    sealed trait BatchEvent
    case class ItemCompleted(itemId: String, attemptId: String, result: ActivityResult)
        extends BatchEvent
    case class HeartbeatMissed(itemId: String, attemptId: String) extends BatchEvent
    case class ItemTimedOut(itemId: String, attemptId: String)    extends BatchEvent

    val eventQueue = LinkedBlockingQueue[BatchEvent]()
    // Hands a completion either to the event loop or, once the batch has returned (e.g. an item
    // still cancelling after the grace period), straight to the store, so a late result lands
    val completionLock = Object()
    var batchReturned  = false
    // Interrupted while its work goes on: a result that comes now belongs to the next batch
    var detached = false

    // Track running items
    val runningItems  = ConcurrentHashMap[String, ItemRecord]()
    val lastBeats     = ConcurrentHashMap[String, java.lang.Long]()
    val heartbeatJobs = ConcurrentHashMap[String, java.util.concurrent.Future[?]]()
    // Attempts that were given up but may still work, with the time until which each keeps its slot
    val abandoned = mutable.Map.empty[String, Long]

    val threadFactory =
      new ThreadFactory:
        override def newThread(r: Runnable): Thread =
          val t = Thread(r, s"wvlet-batch-${stageName}")
          t.setDaemon(true)
          t

    // admitNext bounds the running items. The thread of an abandoned attempt may never return
    val workerPool = Executors.newCachedThreadPool(threadFactory)
    val timer      = Executors.newSingleThreadScheduledExecutor(threadFactory)

    // The mutable state of each item, keyed by itemId
    val itemStates = mutable.Map.from(allItems.map(r => r.itemId -> r))

    def beat(itemId: String): Unit = lastBeats.put(itemId, System.currentTimeMillis())

    // Record a state transition of the current attempt. The store fences it; when rejected
    // (e.g. a task queue already recorded the worker's outcome), the stored record wins
    def settle(record: ItemRecord): Unit =
      val accepted = store.reportResult(
        record.itemId,
        record.attemptId,
        record.state,
        record.output,
        record.error,
        record.finishedAtMillis.getOrElse(System.currentTimeMillis())
      )
      itemStates(record.itemId) =
        if accepted then
          record
        else
          store.getItem(record.itemId).getOrElse(record)

    def submitItem(record: ItemRecord): Unit =
      // A resumed attempt keeps its identity: the executor awaits the attempt it still tracks
      val resume    = resumable.remove(record.itemId)
      val attemptId =
        if resume then
          record.attemptId
        else
          ULID.newULIDString
      val startedAt = System.currentTimeMillis()
      val running   = record.copy(
        state =
          if resume && record.state == ItemState.Cancelling.stateName then
            record.state
          else
            ItemState.Running.stateName
        ,
        attemptId = attemptId,
        attempts =
          if resume then
            record.attempts
          else
            record.attempts + 1
        ,
        startedAtMillis = record.startedAtMillis.filter(_ => resume).orElse(Some(startedAt)),
        finishedAtMillis = None,
        leaseExpiresAtMillis = Some(startedAt + config.leaseTimeoutMillis)
      )
      if !resume then
        store.saveItem(running)
      itemStates(record.itemId) = running
      runningItems.put(record.itemId, running)
      beat(record.itemId)

      val request = ActivityRequest(
        activityType = activityType,
        invocationId = record.itemId,
        attemptId = attemptId,
        input = baseInput + ("item" -> record.itemKey),
        config = ActivityConfig(
          timeoutMillis = config.timeoutMillis,
          heartbeatMillis = config.heartbeatMillis
        )
      )

      workerPool.submit(
        new Runnable:
          override def run(): Unit =
            val result =
              try
                executor.execute(
                  request,
                  () =>
                    beat(record.itemId)
                    store.refreshItemLease(
                      record.itemId,
                      attemptId,
                      System.currentTimeMillis() + config.leaseTimeoutMillis
                    )
                )
              catch
                case NonFatal(e) =>
                  ActivityResult.Failed(
                    Option(e.getMessage).getOrElse(e.toString),
                    retryable = false
                  )
                case e: InterruptedException =>
                  throw e
                case e: Throwable =>
                  // Unreported, a fatal error (e.g. a missing class) would leave the batch waiting
                  error(s"Item ${record.itemKey} failed", e)
                  ActivityResult.Failed(e.toString, retryable = false)
            completionLock.synchronized {
              if batchReturned then
                if !detached then
                  reportLate(terminalRecord(running, result))
              else
                eventQueue.put(ItemCompleted(record.itemId, attemptId, result))
            }
          end run
      )

      // Schedule heartbeat checks
      config
        .heartbeatMillis
        .foreach { interval =>
          val check = timer.scheduleAtFixedRate(
            new Runnable:
              override def run(): Unit =
                val last = Option(lastBeats.get(record.itemId)).map(_.longValue).getOrElse(0L)
                if System.currentTimeMillis() - last > interval then
                  eventQueue.put(HeartbeatMissed(record.itemId, attemptId))
            ,
            interval,
            interval,
            TimeUnit.MILLISECONDS
          )
          heartbeatJobs.put(record.itemId, check)
        }

      // Schedule timeout
      config
        .timeoutMillis
        .foreach { timeout =>
          timer.schedule(
            new Runnable:
              override def run(): Unit = eventQueue.put(ItemTimedOut(record.itemId, attemptId))
            ,
            timeout,
            TimeUnit.MILLISECONDS
          )
        }

    end submitItem

    def cleanupItem(itemId: String): Unit =
      runningItems.remove(itemId)
      lastBeats.remove(itemId)
      Option(heartbeatJobs.remove(itemId)).foreach(_.cancel(false))

    def admitNext(): Unit =
      val now = System.currentTimeMillis()
      abandoned.filterInPlace((_, until) => now < until)
      def hasRoom =
        runningItems.size() + abandoned.size < config.concurrency.max(1) ||
          resumable.contains(pending.head.itemId)
      // A completion can arrive together with the interruption that ends this batch. An item admitted
      // then would be recorded as running without ever starting
      def goesOn = !cancelRequested && !Thread.currentThread().isInterrupted
      while pending.nonEmpty && hasRoom && goesOn do
        val next = pending.dequeue()
        // Skip items that reached a terminal state during recovery
        if !ItemState.fromString(next.state).exists(_.isTerminal) then
          submitItem(next)

    var cancellationHandled          = false
    var cancelDeadline: Option[Long] = None

    def handleCancellation(): Unit =
      cancelDeadline = Some(System.currentTimeMillis() + config.cancelGraceMillis)
      // The work of these runs already, so it must be stopped as well
      pending.dequeueAll(r => resumable.contains(r.itemId)).foreach(submitItem)
      // Cancel running items. Conditional store updates keep fields other writers (e.g. a task
      // queue recording the claiming worker) intact
      runningItems
        .values()
        .asScala
        .foreach { item =>
          val cancelling = item.copy(state = ItemState.Cancelling.stateName)
          despiteErrors(item)(store.markCancelling(item.itemId, item.attemptId))
          itemStates(item.itemId) = cancelling
          despiteErrors(item)(
            executor.cancel(item.attemptId) match
              case CancelAck.Acknowledged =>
                settle(
                  cancelling.copy(
                    state = ItemState.Cancelled.stateName,
                    finishedAtMillis = Some(System.currentTimeMillis()),
                    leaseExpiresAtMillis = None
                  )
                )
                cleanupItem(item.itemId)
              case CancelAck.Unknown =>
                // Leave in cancelling state; the event loop will handle timeout/completion
                ()
          )
        }

      // Cancel queued items, after the running ones, which would work on while the store is slow
      while pending.nonEmpty do
        val item = pending.dequeue()
        despiteErrors(item)(
          settle(
            item.copy(
              state = ItemState.Cancelled.stateName,
              finishedAtMillis = Some(System.currentTimeMillis())
            )
          )
        )

    end handleCancellation

    // The other items are still to be cancelled
    def despiteErrors(item: ItemRecord)(body: => Unit): Unit =
      try
        body
      catch
        case NonFatal(e) =>
          warn(s"Failed to cancel item ${item.itemKey}: ${e.getMessage}")

    def complete(itemId: String, attemptId: String, result: ActivityResult): Unit =
      val current = itemStates(itemId)
      // Reject stale completions
      if current.attemptId != attemptId then
        debug(
          s"Rejecting stale completion for item ${current.itemKey}: " +
            s"expected attempt ${current.attemptId}, got ${attemptId}"
        )
      else
        settle(terminalRecord(current, result))
        cleanupItem(itemId)

    // Ends an attempt without knowing its outcome. Its work may go on, so it keeps its slot
    def giveUp(current: ItemRecord, reason: String): Unit =
      settle(terminalRecord(current, ActivityResult.Uncertain(reason)))
      cleanupItem(current.itemId)
      abandoned(current.attemptId) = System.currentTimeMillis() + config.leaseTimeoutMillis

    def handleCancelRequest(): Unit =
      if cancelRequested && !cancellationHandled then
        cancellationHandled = true
        // A second interruption would leave the other items running
        Uninterruptible(handleCancellation())

    // Running items keep the event loop alive until the cancel grace period ends
    def awaitingItems: Boolean =
      runningItems.size() > 0 && cancelDeadline.forall(System.currentTimeMillis() < _)

    // Lease refresh for running items
    val leaseInterval = (config.leaseTimeoutMillis / 3).max(1L)
    timer.scheduleAtFixedRate(
      new Runnable:
        override def run(): Unit = runningItems
          .values()
          .asScala
          .foreach { item =>
            try
              store.refreshItemLease(
                item.itemId,
                item.attemptId,
                System.currentTimeMillis() + config.leaseTimeoutMillis
              )
            catch
              case NonFatal(e) =>
                debug(s"Failed to refresh lease for item ${item.itemKey}: ${e.getMessage}")
          }
      ,
      leaseInterval,
      leaseInterval,
      TimeUnit.MILLISECONDS
    )

    var interrupted = false
    try
      // Before the loop, which waits for the attempts to resume to confirm
      handleCancelRequest()
      admitNext()

      while awaitingItems || (pending.nonEmpty && !cancelRequested) do
        handleCancelRequest()

        eventQueue.poll(1, TimeUnit.SECONDS) match
          case null                                     =>
          case ItemCompleted(itemId, attemptId, result) =>
            abandoned.remove(attemptId)
            complete(itemId, attemptId, result)

          case HeartbeatMissed(itemId, attemptId) =>
            val current = itemStates(itemId)
            if current.attemptId == attemptId && current.state == ItemState.Running.stateName then
              giveUp(current, "Heartbeat missed")

          case ItemTimedOut(itemId, attemptId) =>
            val current = itemStates(itemId)
            if current.attemptId == attemptId && (
                current.state == ItemState.Running.stateName ||
                  current.state == ItemState.Cancelling.stateName
              )
            then
              giveUp(current, "Activity timed out")
        end match
        // No-op after a cancellation: admission has stopped
        admitNext()
      end while
      handleCancelRequest()
    catch
      case e: InterruptedException =>
        // The caller stopped waiting: request cancellation so no item keeps running unnoticed,
        // unless a later batch can await the items. See `batchInterrupt` in
        // formal/WvletFormal/Activity/Protocol.lean
        interrupted = true
        if executor.outlivesBatch && !cancelRequested then
          detached = true
        else
          cancelRequested = true
          handleCancelRequest()
        throw e
    finally
      completionLock.synchronized {
        batchReturned = true
      }
      // Settle completions queued after the loop's last poll
      Iterator
        .continually(eventQueue.poll())
        .takeWhile(_ != null)
        .foreach {
          case ItemCompleted(itemId, attemptId, result) =>
            complete(itemId, attemptId, result)
          case _ =>
        }
      // Items still cancelling after the grace period keep running so their result can land.
      // Otherwise interrupt the workers (a caller interruption, or timed-out items)
      if cancelDeadline.isDefined && !interrupted then
        workerPool.shutdown()
      else
        workerPool.shutdownNow()
      timer.shutdownNow()
    end try

    BatchResult(
      stageName = stageName,
      items = allItems.map(r => itemStates.getOrElse(r.itemId, r)),
      cancelled = cancelRequested
    )

  end execute

  /** Writes the result of an attempt that finished after its batch returned */
  private def reportLate(record: ItemRecord): Unit =
    try
      store.reportResult(
        record.itemId,
        record.attemptId,
        record.state,
        record.output,
        record.error,
        record.finishedAtMillis.getOrElse(System.currentTimeMillis())
      )
    catch
      case NonFatal(e) =>
        debug(s"Failed to record the late result of item ${record.itemKey}: ${e.getMessage}")

  /** The record of an attempt that reached the given outcome */
  private def terminalRecord(current: ItemRecord, result: ActivityResult): ItemRecord =
    val finished = current.copy(
      finishedAtMillis = Some(System.currentTimeMillis()),
      leaseExpiresAtMillis = None
    )
    result match
      case ActivityResult.Completed(output) =>
        finished.copy(
          state = ItemState.Succeeded.stateName,
          output = Some(ActivityJson.encode(output))
        )
      case ActivityResult.Failed(error, _) =>
        finished.copy(state = ItemState.Failed.stateName, error = Some(error))
      case ActivityResult.Cancelled =>
        finished.copy(state = ItemState.Cancelled.stateName)
      case ActivityResult.Uncertain(reason) =>
        finished.copy(state = ItemState.Uncertain.stateName, error = Some(reason))

end BatchExecutor
